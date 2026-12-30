//! Fleet status reads: the per-agent facts core's fleet view holds.
//!
//! The view (`prefrontal_core_module::fleet_status`) keeps every live agent's
//! status in memory and recomputes only what a commit could have changed. So
//! the facts are read in independent groups, each declaring the tables it
//! reads; the change feed names the tables a commit touched, and the view
//! re-reads only the groups those tables feed. All groups one pass needs are
//! read in a single read transaction, so one pass sees one committed state.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use rusqlite::{Connection, OptionalExtension};
use serde::Serialize;

use crate::entorhinal_residence::{HoldingComputer, WaitingModule};
use crate::fonso_admission::{AdmissionMarkers, FONSO_ROLE_SQL};
use crate::hire_request::{fleet_start_statuses, AppStartStatus};
use crate::runner_head::switch_harness::SwitchState;
use crate::runner_head_typed::{fleet_plan_candidates, fleet_plan_in, FleetPlan};
use crate::{AlfonsoCoreStore, CoreStoreError, FleetBoardStatus};

mod boards;
pub(crate) mod pauses;
pub use boards::FleetBoardStamp;
pub use pauses::FleetPause;

/// One independently recomputed part of an agent's fleet status.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum FleetGroup {
    /// Which agents are live, where each resides, and the workspace
    /// placement that attributes asks to agents. Every other group depends on it.
    Residence,
    /// The head's status post and its lane summaries.
    Board,
    /// Running work per kind.
    Work,
    /// Open asks to the user, attributed to agents.
    Asks,
    /// Committed DND layers applying to heads, never to worker rows.
    Dnd,
    /// Unread delivered attention/urgent notices, including muted notices.
    Notices,
    /// Harness switches still holding an agent on behalf of an app.
    Switch,
    /// Runner-head plans accepted but not applied yet.
    Plan,
    /// The latest failed turn for a head whose live chat is on this computer.
    LastTurnFailure,
    Pause,
}

impl FleetGroup {
    pub fn name(self) -> &'static str {
        match self {
            Self::Residence => "residence",
            Self::Board => "board",
            Self::Work => "work",
            Self::Asks => "asks",
            Self::Dnd => "dnd",
            Self::Notices => "notices",
            Self::Switch => "switch",
            Self::Plan => "plan",
            Self::LastTurnFailure => "last_turn_failure",
            Self::Pause => "pause",
        }
    }

    pub const ALL: [FleetGroup; 10] = [
        FleetGroup::Residence,
        FleetGroup::Board,
        FleetGroup::Work,
        FleetGroup::Asks,
        FleetGroup::Dnd,
        FleetGroup::Notices,
        FleetGroup::Switch,
        FleetGroup::Plan,
        FleetGroup::LastTurnFailure,
        FleetGroup::Pause,
    ];

    /// Every table this group's read touches. A test runs each group's read
    /// under an authorizer and fails on a table missing here, because a
    /// missing table means a commit to it never refreshes the view.
    pub fn input_tables(self) -> &'static [&'static str] {
        match self {
            // `agent` is a view over the identity replica, residence and
            // runtime tables, which are listed instead.
            FleetGroup::Residence => &[
                "agent_identity_replica_agent",
                "agent_identity_replica_state",
                "agent_identity_cutover",
                "agent_residence",
                "agent_runtime",
                "entorhinal_residence",
                "agent_placement",
                "agent_placement_state",
                "runner_head_binding",
                "runner_head_probe_retry",
                "entorhinal_head_session_end",
                "agent_placement_workspace",
                // Whether a hired agent's chat didn't start.
                "hire_requests",
                "catalog_hire_deferred_start",
                "catalog_cutover_pending_local_hire",
                "hire_decisions",
                "ask_requests",
                // Whether an agent waits for a module its chat needs.
                "runner_head_delivery_refusals",
                // Replacement or restore admission can hold a Fonso without a hire.
                "module_config",
                "inbox_move_hold_claim",
                "agent_move_incoming",
                "agent_move_freeze",
                "agent_move_tombstone",
                "import_run",
                "import_run_row",
            ],
            FleetGroup::Board => &[
                "board_block",
                "board_lane",
                "board_item",
                "board_generation_state",
                "ask_kept_for_later",
                "agent_identity_replica_agent",
                "agent_residence",
                "agent_runtime",
                "machine_binding",
            ],
            FleetGroup::Work => &[
                "agent_identity_replica_agent",
                "agent_residence",
                "agent_runtime",
                "session_scope",
                "work_owner",
                "manager_task",
                "manager_task_evaluation",
                // A pause or resume moves a worker between the running and paused lists.
                "manager_task_pause",
                "work_items",
                "work_item_executions",
                "agent_sidekick_work",
                "awaited_work",
                "consult",
                // A paused consult or campaign moves between the running and paused lists too.
                "consult_pause",
                "campaign",
                "work_graph_mint",
                "llm_attempt",
            ],
            FleetGroup::Asks => &["ask_requests"],
            FleetGroup::Notices => &["user_notice"],
            FleetGroup::Switch => &["runner_head_harness_switch"],
            FleetGroup::Plan => &[
                "runner_head_binding",
                "runner_head_state",
                "runner_head_journal",
                "runner_head_plan",
                "runner_head_text_item",
                "runner_head_tool_snapshot",
            ],
            FleetGroup::Dnd => &[
                "inbox_dnd_layer",
                "inbox_move_hold_claim",
                "agent_identity_replica_agent",
                "agent_residence",
                "agent_runtime",
            ],
            FleetGroup::LastTurnFailure => &[
                "runner_head_turn_failures",
                "runner_head_binding",
                "entorhinal_residence",
                "agent_identity_replica_agent",
                "agent_residence",
            ],
            FleetGroup::Pause => &[
                "runner_head_observation",
                "runner_head_binding",
                "entorhinal_residence",
                "agent_identity_replica_agent",
                "agent_residence",
            ],
        }
    }

    fn wake_inputs(self) -> impl Iterator<Item = &'static str> {
        self.input_tables().iter().map(|table| match *table {
            "module_config" => crate::change_feed::ADMISSION_CONFIG_INPUT,
            "runner_head_observation" => pauses::PAUSE_INPUT,
            table => table,
        })
    }

    /// The groups a commit touching `tables` may have changed.
    pub fn touched_by<'a>(tables: impl IntoIterator<Item = &'a str>) -> BTreeSet<FleetGroup> {
        let tables: BTreeSet<&str> = tables.into_iter().collect();
        Self::ALL
            .into_iter()
            .filter(|group| group.wake_inputs().any(|table| tables.contains(table)))
            .collect()
    }
}

/// What wakes the fleet. Only admission-related keys in `module_config` can, and only
/// a changed pause in `runner_head_observation`.
pub fn fleet_status_input_tables() -> BTreeSet<&'static str> {
    FleetGroup::ALL
        .into_iter()
        .flat_map(FleetGroup::wake_inputs)
        .collect()
}

pub(crate) fn residence_touched(tables: &std::collections::HashSet<String>) -> bool {
    FleetGroup::Residence
        .wake_inputs()
        .any(|table| tables.contains(table))
}

/// One live agent as the residence group reads it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FleetAgent {
    pub agent_id: String,
    /// The agent's last accepted location, when the claim includes an id and name.
    pub computer: Option<HoldingComputer>,
    pub waiting_modules: Vec<WaitingModule>,
    pub waiting_modules_known: bool,
    pub supervisor_agent_id: Option<String>,
    pub reports_to: Option<crate::workspace_read::ReportingHead>,
    pub seat: Option<String>,
    pub workspace: Option<FleetWorkspace>,
    pub project_id: Option<String>,
    pub project_name: Option<String>,
    pub project_roots: Vec<String>,
    pub working_root: Option<String>,
    pub harness: Option<String>,
    pub session: Option<String>,
    pub released_here: Option<crate::ReleasedHere>,
    pub probe: bool,
    /// Why a Fonso has no chat yet or cannot take messages.
    pub start_status: Option<AppStartStatus>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct FleetWorkspace {
    pub id: String,
    pub name: Option<String>,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize)]
pub struct FleetBoardLanes {
    pub lanes: Vec<FleetLaneSummary>,
    pub truncated: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct FleetLaneSummary {
    pub lane_id: String,
    pub title: String,
    pub pending: i64,
    pub active: i64,
    pub blocked: i64,
    pub done: i64,
    pub on_user: i64,
}

/// One agent's board group: its status post (None when it has none) and lanes.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FleetBoardPart {
    pub status: Option<FleetBoardStatus>,
    pub lanes: FleetBoardLanes,
}

/// One agent's asks group. `count` is None when the agent has neither a
/// resident session nor project roots, so its asks cannot be attributed.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FleetAsksPart {
    pub count: Option<i64>,
    pub latest_asked_at_ms: Option<i64>,
}

#[derive(Clone, Debug)]
pub struct FleetSwitchPart {
    pub switch_id: String,
    pub state: SwitchState,
    pub target_harness: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, serde::Deserialize)]
pub struct FleetLastTurnFailure {
    pub at_ms: i64,
    pub code: String,
    pub message: String,
    pub in_a_row: i64,
}

/// What one pass read. Groups not read are None; the view keeps its held
/// values for them, which are current because none of their inputs changed.
/// A failed agent/group is absent from its map and recorded in `failures`.
/// On a board-local pass, `reused_boards` explicitly names held boards that
/// are still current and are not in the rebuilt `boards` map.
#[derive(Clone, Debug, Default)]
pub struct FleetRead {
    pub agents: Vec<FleetAgent>,
    pub residence_stamp: Option<FleetResidenceStamp>,
    pub boards: Option<BTreeMap<String, FleetBoardPart>>,
    pub reused_boards: BTreeSet<String>,
    pub board_stamp: Option<Arc<FleetBoardStamp>>,
    pub work: Option<BTreeMap<String, BTreeMap<String, i64>>>,
    pub waiting_counts: Option<BTreeMap<String, BTreeMap<String, i64>>>,
    pub asks: Option<BTreeMap<String, FleetAsksPart>>,
    pub dnd: Option<BTreeMap<String, Vec<FleetDndLayer>>>,
    pub notices: Option<(BTreeMap<String, i64>, i64)>,
    pub switches: Option<BTreeMap<String, FleetSwitchPart>>,
    pub plans: Option<BTreeMap<String, FleetPlan>>,
    pub last_turn_failures: Option<BTreeMap<String, FleetLastTurnFailure>>,
    pub pauses: Option<BTreeMap<String, FleetPause>>,
    pub failures: Vec<FleetGroupFailure>,
    /// The task-state token ([`AlfonsoCoreStore::fleet_work_token`]) read in the
    /// same transaction as `work`; `None` when this read did not count work.
    pub work_token: Option<Vec<u8>>,
}

/// A residence reading that no observed residence commit raced.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FleetResidenceStamp {
    revision: u64,
    cut: bool,
}

/// A data-read failure attributed to an agent and group, not a store-wide failure.
#[derive(Clone, Debug)]
pub struct FleetGroupFailure {
    pub agent_id: String,
    pub group: FleetGroup,
    pub code: String,
    pub error: String,
}

impl FleetRead {
    /// The groups this read carries.
    pub fn groups(&self) -> BTreeSet<FleetGroup> {
        let mut groups = BTreeSet::from([FleetGroup::Residence]);
        if self.boards.is_some() {
            groups.insert(FleetGroup::Board);
        }
        if self.work.is_some() {
            groups.insert(FleetGroup::Work);
        }
        if self.asks.is_some() {
            groups.insert(FleetGroup::Asks);
        }
        if self.dnd.is_some() {
            groups.insert(FleetGroup::Dnd);
        }
        if self.notices.is_some() {
            groups.insert(FleetGroup::Notices);
        }
        if self.switches.is_some() {
            groups.insert(FleetGroup::Switch);
        }
        if self.plans.is_some() {
            groups.insert(FleetGroup::Plan);
        }
        if self.last_turn_failures.is_some() {
            groups.insert(FleetGroup::LastTurnFailure);
        }
        if self.pauses.is_some() {
            groups.insert(FleetGroup::Pause);
        }
        groups
    }
}

#[derive(Debug)]
pub enum FleetStatusReadError {
    /// The cut registry has not committed a ready replica yet.
    NotActivated,
    /// A live agent belongs to a project but no placement is committed, so
    /// asks cannot be attributed.
    PlacementUnavailable,
    Storage(CoreStoreError),
}

impl From<rusqlite::Error> for FleetStatusReadError {
    fn from(error: rusqlite::Error) -> Self {
        FleetStatusReadError::Storage(CoreStoreError::new(error.to_string()))
    }
}

impl AlfonsoCoreStore {
    /// Read the residence group and `wanted` in one read transaction. When the
    /// residence read differs from `held` (an agent joined, left, moved or
    /// changed project), every group is read, because each depends on it.
    pub fn read_fleet_status(
        &self,
        wanted: &BTreeSet<FleetGroup>,
        held: Option<&[FleetAgent]>,
    ) -> Result<FleetRead, FleetStatusReadError> {
        self.read_fleet_status_with_board_reuse(wanted, held, None)
    }

    /// On a board-local wake, allow reuse of the successful summaries from the
    /// read that returned `board_stamp`. Full and non-local passes pass None.
    pub fn read_fleet_status_with_board_reuse(
        &self,
        wanted: &BTreeSet<FleetGroup>,
        held: Option<&[FleetAgent]>,
        board_stamp: Option<&FleetBoardStamp>,
    ) -> Result<FleetRead, FleetStatusReadError> {
        self.read_fleet_status_retained(wanted, held, board_stamp, None)
    }

    /// Reuse residence only if its revision still holds over the whole group
    /// read. A concurrent residence commit takes the ordinary snapshot path.
    pub fn read_fleet_status_retained(
        &self,
        wanted: &BTreeSet<FleetGroup>,
        held: Option<&[FleetAgent]>,
        board_stamp: Option<&FleetBoardStamp>,
        residence_stamp: Option<FleetResidenceStamp>,
    ) -> Result<FleetRead, FleetStatusReadError> {
        let before = self.fleet_residence_stamp();
        let reuse_residence = held.is_some()
            && before.is_some()
            && before == residence_stamp
            && !wanted.contains(&FleetGroup::Residence);
        let read = self.read_fleet_snapshot(wanted, held, board_stamp, reuse_residence);
        let after = self.fleet_residence_stamp();
        if reuse_residence && before != after {
            // Read the new membership and the dependent groups together.
            return self.read_fleet_snapshot(wanted, held, board_stamp, false);
        }
        read.map(|mut read| {
            if before == after {
                read.residence_stamp = before;
            }
            read
        })
    }

    fn fleet_residence_stamp(&self) -> Option<FleetResidenceStamp> {
        if self.is_read_only() {
            return None;
        }
        Some(FleetResidenceStamp {
            revision: self.change_feed().fleet_residence_revision()?,
            cut: self.fleet_status_cut(),
        })
    }

    fn read_fleet_snapshot(
        &self,
        wanted: &BTreeSet<FleetGroup>,
        held: Option<&[FleetAgent]>,
        board_stamp: Option<&FleetBoardStamp>,
        reuse_residence: bool,
    ) -> Result<FleetRead, FleetStatusReadError> {
        let cut = self.fleet_status_cut();
        // The tokens and the data they validate come from one snapshot.
        self.with_read(|c| {
            let read = match held.filter(|_| reuse_residence) {
                Some(agents) => {
                    fleet_groups_in(c, wanted, agents.to_vec(), false, board_stamp, self)
                }
                None => fleet_status_in(c, cut, wanted, held, board_stamp, self),
            };
            Ok(read.map(|mut read| {
                if read.work.is_some() {
                    // A store without the token (an old test fixture) just
                    // recounts work on every task commit, as before.
                    read.work_token = work_token_in(c).unwrap_or(None);
                }
                read
            }))
        })
        .map_err(FleetStatusReadError::Storage)?
    }

    /// A token that changes whenever any task's id, session, state, status or
    /// finalization changes: every `manager_task` column the work counts read.
    /// A commit that only moves a task's progress or clocks leaves it as it
    /// was, so the fleet view can keep its counts. `None` when the store has no
    /// such token.
    pub fn fleet_work_token(&self) -> Result<Option<Vec<u8>>, CoreStoreError> {
        self.with_read(work_token_in)
    }

    /// Whether the fleet read uses the cut registry's tables. Production
    /// stores are always cut; historical test fixtures may not be.
    pub(crate) fn fleet_status_cut(&self) -> bool {
        #[cfg(any(test, feature = "fault-seams"))]
        return self.is_agent_identity_cut();
        #[cfg(not(any(test, feature = "fault-seams")))]
        true
    }
}

pub(crate) fn fleet_status_in(
    c: &Connection,
    cut: bool,
    wanted: &BTreeSet<FleetGroup>,
    held: Option<&[FleetAgent]>,
    board_stamp: Option<&FleetBoardStamp>,
    store: &AlfonsoCoreStore,
) -> Result<FleetRead, FleetStatusReadError> {
    let mut residence_timing = store.access_timing.start_named(
        "read_fleet_status:residence",
        crate::access_timing::AccessKind::Read,
    );
    residence_timing.acquired();
    if cut {
        let state: String = c.query_row(
            "SELECT state FROM agent_identity_cutover WHERE singleton=1",
            [],
            |r| r.get(0),
        )?;
        let pair_present = crate::agent_identity_replica::applied_pair(c)?.is_some();
        if !matches!(state.as_str(), "replica_ready" | "active") || !pair_present {
            return Err(FleetStatusReadError::NotActivated);
        }
    }
    let (placement_ready, markers) = fleet_placement_and_admission(c)?;
    let mut agents = residence_in(c, cut, store.is_read_only(), !markers.is_empty())?;
    let ids: Vec<&str> = agents.iter().map(|agent| agent.agent_id.as_str()).collect();
    let mut starts = fleet_start_statuses(c, store.is_read_only(), &ids, &markers)?;
    for agent in &mut agents {
        agent.start_status = starts.remove(&agent.agent_id);
    }
    if agents.iter().any(|agent| agent.project_id.is_some()) && !placement_ready {
        return Err(FleetStatusReadError::PlacementUnavailable);
    }
    drop(residence_timing);
    let all = held.is_none_or(|held| held != agents.as_slice());
    fleet_groups_in(c, wanted, agents, all, board_stamp, store)
}

fn fleet_groups_in(
    c: &Connection,
    wanted: &BTreeSet<FleetGroup>,
    agents: Vec<FleetAgent>,
    all: bool,
    board_stamp: Option<&FleetBoardStamp>,
    store: &AlfonsoCoreStore,
) -> Result<FleetRead, FleetStatusReadError> {
    let wants = |group| all || wanted.contains(&group);
    let mut failures = Vec::new();
    let board_read = wants(FleetGroup::Board)
        .then(|| {
            time_group(store, "read_fleet_status:board", || {
                boards::read(
                    c,
                    &agents,
                    &mut failures,
                    if all { None } else { board_stamp },
                )
            })
        })
        .transpose()?;
    let (boards, reused_boards, board_stamp) = match board_read {
        Some(boards) => (
            Some(boards.rebuilt),
            boards.reused,
            boards.stamp.map(Arc::new),
        ),
        None => (None, BTreeSet::new(), None),
    };
    let work = wants(FleetGroup::Work)
        .then(|| {
            time_group(store, "read_fleet_status:work", || {
                read_heads(&agents, FleetGroup::Work, &mut failures, |agents| {
                    let ids: Vec<&str> =
                        agents.iter().map(|agent| agent.agent_id.as_str()).collect();
                    crate::agent_details::running_counts_in(c, &ids)
                })
            })
        })
        .transpose()?;
    let waiting_counts = wants(FleetGroup::Work)
        .then(|| {
            time_group(store, "read_fleet_status:waiting_counts", || {
                read_heads(&agents, FleetGroup::Work, &mut failures, |agents| {
                    let ids: Vec<_> = agents.iter().map(|agent| agent.agent_id.as_str()).collect();
                    crate::agent_details::waiting_counts_in(c, &ids)
                })
            })
        })
        .transpose()?;
    let asks = wants(FleetGroup::Asks)
        .then(|| {
            time_group(store, "read_fleet_status:asks", || {
                read_heads(&agents, FleetGroup::Asks, &mut failures, |agents| {
                    asks_in(c, agents)
                })
            })
        })
        .transpose()?;
    let dnd = wants(FleetGroup::Dnd)
        .then(|| time_group(store, "read_fleet_status:dnd", || dnd_in(c)))
        .transpose()?;
    let notices = wants(FleetGroup::Notices).then(|| time_group(store,"read_fleet_status:notices",|| {
        let mut q = c.prepare_cached("SELECT subject_agent_id,count(*) FROM user_notice WHERE state='unread'
            AND expired_at IS NULL AND delivered_severity IN ('attention','urgent') GROUP BY subject_agent_id")?;
        let mut counts = BTreeMap::new();
        let mut total = 0;
        for row in q.query_map([],|r| Ok((r.get::<_,Option<String>>(0)?,r.get::<_,i64>(1)?)))? {
            let (subject,count) = row?;
            total += count;
            if let Some(subject) = subject { counts.insert(subject,count); }
        }
        Ok((counts,total))
    })).transpose()?;
    let switches = wants(FleetGroup::Switch)
        .then(|| time_group(store, "read_fleet_status:switch", || switches_in(c)))
        .transpose()?;
    let plans = wants(FleetGroup::Plan)
        .then(|| {
            time_group(store, "read_fleet_status:plan", || {
                let candidates = fleet_plan_candidates(c)?;
                read_heads(&agents, FleetGroup::Plan, &mut failures, |agents| {
                    let mut plans = BTreeMap::new();
                    for agent in agents
                        .iter()
                        .filter(|agent| candidates.contains(&agent.agent_id))
                    {
                        if let Some(plan) = fleet_plan_in(c, &agent.agent_id)? {
                            plans.insert(agent.agent_id.clone(), plan);
                        }
                    }
                    Ok(plans)
                })
            })
        })
        .transpose()?;
    let last_turn_failures = wants(FleetGroup::LastTurnFailure)
        .then(|| {
            time_group(store, "read_fleet_status:last_turn_failure", || {
                last_turn_failures_in(c)
            })
        })
        .transpose()?;
    let pauses = wants(FleetGroup::Pause)
        .then(|| {
            time_group(store, "read_fleet_status:pause", || {
                pauses::pauses_in(c, None)
            })
        })
        .transpose()?;
    Ok(FleetRead {
        agents,
        residence_stamp: None,
        boards,
        reused_boards,
        board_stamp,
        work,
        waiting_counts,
        asks,
        dnd,
        notices,
        switches,
        plans,
        last_turn_failures,
        pauses,
        failures,
        work_token: None,
    })
}

fn last_turn_failures_in(
    c: &Connection,
) -> rusqlite::Result<BTreeMap<String, FleetLastTurnFailure>> {
    // The newest entry owns the streak's visible error. Its run identity
    // records the runner module and native session, but not the adoption time.
    c.prepare_cached(
        "WITH streaks AS (
            SELECT f.agent_id, f.consecutive_errors,
                   json_extract(f.failed_runs_json, '$[#-1]') AS failure,
                   b.runner_module, b.native_session
            FROM runner_head_turn_failures f
            JOIN runner_head_binding b USING (agent_id)
            JOIN agent_identity_replica_agent a USING (agent_id)
            JOIN agent_residence r USING (agent_id)
            LEFT JOIN entorhinal_residence e USING (agent_id)
            WHERE f.consecutive_errors > 0 AND b.adopted_at_ms IS NOT NULL
              AND a.terminal_reason IS NULL AND r.residence_state='live'
              AND r.residence_harness=b.harness
              AND json_extract(r.residence_address_json, '$.session')=b.native_session
              AND COALESCE(e.status, '') NOT IN ('archived', 'held_elsewhere')
         )
         SELECT agent_id, json_extract(failure, '$.at'), json_extract(failure, '$.code'),
                json_extract(failure, '$.message'), consecutive_errors
         FROM streaks
         WHERE json_extract(json_extract(failure, '$.run'), '$[0]')=runner_module
           AND json_extract(json_extract(failure, '$.run'), '$[1]')=native_session",
    )?
    .query_map([], |r| {
        Ok((
            r.get(0)?,
            FleetLastTurnFailure {
                at_ms: r.get(1)?,
                code: r.get(2)?,
                message: r.get(3)?,
                in_a_row: r.get(4)?,
            },
        ))
    })?
    .collect()
}

pub(crate) fn work_token_in(c: &Connection) -> rusqlite::Result<Option<Vec<u8>>> {
    c.prepare_cached("SELECT revision FROM read_input_revision WHERE table_name='manager_task'")?
        .query_row([], |row| row.get(0))
        .optional()
}

fn switches_in(c: &Connection) -> rusqlite::Result<BTreeMap<String, FleetSwitchPart>> {
    let mut query = c.prepare_cached(
        "SELECT agent_id,switch_id,state='stuck',target_harness FROM runner_head_harness_switch
         WHERE phase='open' AND origin='app' AND state IN ('running','stuck')",
    )?;
    let rows = query.query_map([], |row| {
        Ok((
            row.get(0)?,
            FleetSwitchPart {
                switch_id: row.get(1)?,
                state: if row.get(2)? {
                    SwitchState::Stuck
                } else {
                    SwitchState::Running
                },
                target_harness: row.get(3)?,
            },
        ))
    })?;
    rows.collect()
}

// Keep the batched read on the healthy path. Only data/identity errors warrant
// retrying individual agents; I/O, schema and query errors still fail the pass.
fn read_heads<T>(
    agents: &[FleetAgent],
    group: FleetGroup,
    failures: &mut Vec<FleetGroupFailure>,
    read: impl Fn(&[FleetAgent]) -> rusqlite::Result<BTreeMap<String, T>>,
) -> rusqlite::Result<BTreeMap<String, T>> {
    let batch_error = match read(agents) {
        Ok(values) => return Ok(values),
        Err(error) if agents.is_empty() || head_error_code(&error).is_none() => return Err(error),
        Err(error) => error,
    };
    let mut values = BTreeMap::new();
    let failures_before = failures.len();
    for agent in agents {
        match read(std::slice::from_ref(agent)) {
            Ok(part) => values.extend(part),
            Err(error) => {
                let Some(code) = head_error_code(&error) else {
                    return Err(error);
                };
                failures.push(FleetGroupFailure {
                    agent_id: agent.agent_id.clone(),
                    group,
                    code: code.to_owned(),
                    error: error.to_string(),
                });
            }
        }
    }
    if failures.len() == failures_before {
        return Err(batch_error);
    }
    Ok(values)
}

fn head_error_code(error: &rusqlite::Error) -> Option<&'static str> {
    if let Some(code) = crate::rooms::errors::sql_room_error_code(error) {
        return Some(code.as_str());
    }
    match error {
        rusqlite::Error::FromSqlConversionFailure(..)
        | rusqlite::Error::InvalidColumnType(..)
        | rusqlite::Error::IntegralValueOutOfRange(..)
        | rusqlite::Error::Utf8Error(..) => Some("invalid_data"),
        rusqlite::Error::ToSqlConversionFailure(error)
            if error.downcast_ref::<serde_json::Error>().is_some() =>
        {
            Some("invalid_json")
        }
        rusqlite::Error::SqliteFailure(_, Some(message)) if message == "malformed JSON" => {
            Some("invalid_json")
        }
        // The rooms module reports stored JSON it can't parse, such as one
        // head's malformed board status, under this prefix. That is the head's
        // bad data, so only that head is marked unreadable.
        rusqlite::Error::InvalidParameterName(message) if message.starts_with("rooms json: ") => {
            Some("invalid_json")
        }
        _ => None,
    }
}

// These timers record access timing inside the already acquired reader.
// Keeping the checkout outside them preserves one snapshot for the whole fleet.
fn time_group<T>(
    store: &AlfonsoCoreStore,
    label: &'static str,
    read: impl FnOnce() -> rusqlite::Result<T>,
) -> rusqlite::Result<T> {
    let mut timing = store
        .access_timing
        .start_named(label, crate::access_timing::AccessKind::Read);
    timing.acquired();
    read()
}

#[derive(Clone, Debug)]
pub struct FleetDndLayer {
    pub layer: String,
    pub until_ms: Option<i64>,
    pub held_by: Vec<crate::inbox::MoveHoldClaim>,
}

fn dnd_in(c: &Connection) -> rusqlite::Result<BTreeMap<String, Vec<FleetDndLayer>>> {
    let mut layers: BTreeMap<String, Vec<FleetDndLayer>> = BTreeMap::new();
    let mut statement = c.prepare(&format!(
        "SELECT a.agent_id,d.layer,d.until_ms FROM agent a
         JOIN inbox_dnd_layer d ON d.agent_id='' OR d.agent_id=a.agent_id
         WHERE {} AND a.terminal_reason IS NULL
         ORDER BY a.agent_id,d.layer",
        crate::inbox::HEAD_ROLE_SQL.replace("role", "a.role"),
    ))?;
    for layer in statement.query_map([], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, String>(1)?,
            r.get::<_, Option<i64>>(2)?,
        ))
    })? {
        let (agent_id, layer, until_ms) = layer?;
        let held_by = if layer == "move_hold" {
            crate::inbox::move_hold_claims(c, &agent_id)?
        } else {
            Vec::new()
        };
        layers.entry(agent_id).or_default().push(FleetDndLayer {
            layer,
            until_ms,
            held_by,
        });
    }
    Ok(layers)
}

fn fleet_placement_and_admission(c: &Connection) -> rusqlite::Result<(bool, AdmissionMarkers)> {
    // The marker lookup rides the placement readiness statement so a normal
    // read has no additional statements or admission facts to collect.
    let mut statement = c.prepare_cached(&format!(
        "SELECT NULL,NULL FROM agent_placement_state WHERE singleton=1
         UNION ALL SELECT key,value_json FROM module_config WHERE key IN {}",
        AdmissionMarkers::KEYS,
    ))?;
    let mut rows = statement.query([])?;
    let mut placement = false;
    let mut markers = AdmissionMarkers::default();
    while let Some(row) = rows.next()? {
        if let Some(key) = row.get::<_, Option<String>>(0)? {
            markers.load(&key, &row.get::<_, String>(1)?)?;
        } else {
            placement = true;
        }
    }
    Ok((placement, markers))
}

fn residence_in(
    c: &Connection,
    _cut: bool,
    read_only: bool,
    include_confirmed_local: bool,
) -> rusqlite::Result<Vec<FleetAgent>> {
    use crate::released_here::{self, COLUMNS};
    const RELEASE_JOIN: &str = "LEFT JOIN entorhinal_head_session_end e ON e.rowid=(
        SELECT rowid FROM entorhinal_head_session_end
        WHERE agent_id=local.agent_id AND released_at_ms IS NOT NULL
        ORDER BY released_at_ms DESC, rowid DESC LIMIT 1)";
    // Local rows define membership. An identity missing from core is not a
    // dormant row; a core-only row after restore is retained without reminting.
    let has_workspace_names =
        crate::agent_identity_replica::workspace_names_available(c, read_only)?;
    let workspace_name = |alias: &str| {
        if has_workspace_names {
            format!("(SELECT name FROM agent_placement_workspace WHERE workspace_id={alias}.workspace_id AND {alias}.role='workspace_head')")
        } else {
            "NULL".to_owned()
        }
    };
    const COMPUTER_JOIN: &str = "LEFT JOIN entorhinal_residence c ON c.agent_id=local.agent_id";
    const COMPUTER_COLUMNS: &str =
        "c.status,c.holder_box,c.holder_name,c.waiting_modules_json,c.waiting_modules_known";
    // Read-only startup skips migrations and cannot confirm cached observations.
    let computer_columns = if read_only
        && !c.query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info('entorhinal_residence') WHERE name='waiting_modules_json')",
            [],
            |r| r.get::<_, bool>(0),
        )? {
        "c.status,c.holder_box,c.holder_name,NULL,0"
    } else if read_only {
        "c.status,c.holder_box,c.holder_name,c.waiting_modules_json,0"
    } else {
        COMPUTER_COLUMNS
    };
    let confirmed_local = if include_confirmed_local {
        format!("UNION SELECT e.agent_id FROM entorhinal_residence e JOIN agent a USING(agent_id)
                 WHERE {FONSO_ROLE_SQL} AND e.status='held_here' AND e.epoch>0 AND NOT coalesce(e.moving,0)")
    } else {
        String::new()
    };
    let sql = format!("SELECT local.agent_id,a.project_id,d.residence_harness,d.residence_address_json,p.name,p.roots_json,h.project_root,{COLUMNS},coalesce(h.probe,EXISTS(SELECT 1 FROM runner_head_probe_retry WHERE agent_id=local.agent_id)),a.supervisor_agent_id,a.role,a.workspace_id,{},s.agent_id,s.name,{computer_columns}
         FROM (SELECT agent_id FROM agent_runtime UNION SELECT agent_id FROM agent_residence {confirmed_local}) local
           LEFT JOIN agent_identity_replica_agent a ON a.agent_id=local.agent_id
           LEFT JOIN agent_identity_replica_agent s ON s.agent_id=a.supervisor_agent_id
             AND a.role IN ('head', 'workspace_head') AND s.role='workspace_head' AND s.terminal_reason IS NULL
          LEFT JOIN agent_placement p ON p.project_id=a.project_id
          LEFT JOIN runner_head_binding h ON h.agent_id=local.agent_id
         LEFT JOIN agent_residence d ON d.agent_id=local.agent_id
            {COMPUTER_JOIN}
            {RELEASE_JOIN} WHERE a.terminal_reason IS NULL ORDER BY local.agent_id", workspace_name("a"));
    #[cfg(any(test, feature = "fault-seams"))]
    let sql = if !_cut {
        format!("SELECT local.agent_id,local.project_id,local.residence_harness,local.residence_address_json,p.name,p.roots_json,h.project_root,{COLUMNS},coalesce(h.probe,EXISTS(SELECT 1 FROM runner_head_probe_retry WHERE agent_id=local.agent_id)),NULL,local.role,local.workspace_id,{},NULL,NULL,{computer_columns} FROM agent local
         LEFT JOIN agent_placement p ON p.project_id=local.project_id
         LEFT JOIN runner_head_binding h ON h.agent_id=local.agent_id
         {COMPUTER_JOIN}
         {RELEASE_JOIN} WHERE local.terminal_reason IS NULL ORDER BY local.agent_id", workspace_name("local"))
    } else {
        sql
    };
    c.prepare_cached(&sql)?
        .query_map([], |r| {
            let harness: Option<String> = r.get(2)?;
            let address: Option<String> = r.get(3)?;
            // The session is only for display and attribution, never to
            // authorize delivery. A dormant row has no session.
            let session = address
                .as_deref()
                .and_then(crate::residence_session::address_session_text);
            let role: Option<String> = r.get(13)?;
            let workspace_head = role.as_deref() == Some("workspace_head");
            let workspace = if workspace_head {
                let id: Option<String> = r.get(14)?;
                let name = r.get(15)?;
                id.map(|id| FleetWorkspace { id, name })
            } else {
                None
            };
            Ok(FleetAgent {
                agent_id: r.get(0)?,
                computer: HoldingComputer::from_row(r, 18)?,
                waiting_modules: r
                    .get::<_, Option<String>>(21)?
                    .and_then(|modules| serde_json::from_str(&modules).ok())
                    .unwrap_or_default(),
                waiting_modules_known: r.get::<_, Option<bool>>(22)?.unwrap_or_default(),
                supervisor_agent_id: if role.as_deref() == Some("hiree") {
                    r.get(12)?
                } else {
                    None
                },
                reports_to: match r.get::<_, Option<String>>(16)? {
                    Some(agent_id) => Some(crate::workspace_read::ReportingHead {
                        agent_id,
                        name: r.get(17)?,
                    }),
                    None => None,
                },
                seat: role.filter(|_| workspace_head),
                workspace,
                project_id: r.get(1)?,
                project_name: r.get(4)?,
                working_root: crate::agent_identity_replica::project_working_root(
                    address.as_deref(),
                    r.get(6)?,
                ),
                // Optional project metadata must not fail the residence read.
                // Groups requiring valid placement report their own errors.
                project_roots: r
                    .get::<_, Option<String>>(5)?
                    .and_then(|v| serde_json::from_str(&v).ok())
                    .unwrap_or_default(),
                harness,
                session,
                released_here: released_here::from_row(r, 7)?,
                probe: r.get(11)?,
                start_status: None,
            })
        })?
        .collect()
}

fn asks_in(
    c: &Connection,
    agents: &[FleetAgent],
) -> rusqlite::Result<BTreeMap<String, FleetAsksPart>> {
    let projects = serde_json::to_string(
        &agents
            .iter()
            .filter_map(|a| a.project_id.as_deref())
            .collect::<Vec<_>>(),
    )
    .unwrap();
    let ids = serde_json::to_string(
        &agents
            .iter()
            .map(|a| a.agent_id.as_str())
            .collect::<Vec<_>>(),
    )
    .unwrap();
    let roots = c
        .prepare_cached("SELECT project_id,roots_json FROM agent_placement WHERE project_id IN (SELECT value FROM json_each(?1)) ORDER BY project_id")?
        .query_map([projects], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
        .map(|row| {
            let (id, json) = row?;
            let roots: Vec<String> = serde_json::from_str(&json)
                .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
            Ok((id, roots))
        })
        .collect::<rusqlite::Result<BTreeMap<_, _>>>()?;
    let asks = c
        .prepare_cached(
            "SELECT COALESCE(a.asker_agent_id,a.head_agent_id),a.asked_at FROM ask_requests a
             WHERE a.recipient_kind='user' AND a.answered_at IS NULL AND a.canceled_at IS NULL
               AND a.auto_proceeded_at IS NULL
               AND COALESCE(a.asker_agent_id,a.head_agent_id) IN (SELECT value FROM json_each(?1))",
        )?
        .query_map([ids], |r| {
            Ok((r.get::<_, Option<String>>(0)?, r.get::<_, i64>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(agents
        .iter()
        .map(|agent| {
            let project_roots = agent
                .project_id
                .as_ref()
                .and_then(|p| roots.get(p))
                .filter(|r| !r.is_empty());
            let pending = asks
                .iter()
                .filter(|(asker, _)| asker.as_deref() == Some(agent.agent_id.as_str()))
                .collect::<Vec<_>>();
            // Without placement roots, a session, or an attributed ask, this
            // read still cannot claim a known zero. A stored agent ID makes a
            // positive count available even after its residence ends.
            let attributed =
                project_roots.is_some() || agent.session.is_some() || !pending.is_empty();
            let part = FleetAsksPart {
                count: attributed.then_some(pending.len() as i64),
                latest_asked_at_ms: pending.iter().map(|(_, at)| *at).max(),
            };
            (agent.agent_id.clone(), part)
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn head_data_errors_are_isolated_in_each_summary_group() {
        let agents = ["bad", "good"].map(|id| FleetAgent {
            computer: None,
            waiting_modules: Vec::new(),
            waiting_modules_known: false,
            agent_id: id.into(),
            supervisor_agent_id: None,
            reports_to: None,
            seat: None,
            workspace: None,
            project_id: None,
            project_name: None,
            project_roots: Vec::new(),
            working_root: None,
            harness: None,
            session: None,
            released_here: None,
            probe: false,
            start_status: None,
        });
        for group in [FleetGroup::Board, FleetGroup::Work, FleetGroup::Asks] {
            let mut failures = Vec::new();
            let parts = read_heads(&agents, group, &mut failures, |heads| {
                if heads.iter().any(|agent| agent.agent_id == "bad") {
                    return Err(rusqlite::Error::InvalidColumnType(
                        0,
                        "count".into(),
                        rusqlite::types::Type::Text,
                    ));
                }
                Ok(heads
                    .iter()
                    .map(|agent| (agent.agent_id.clone(), 7))
                    .collect())
            })
            .unwrap();
            assert_eq!(parts, BTreeMap::from([("good".into(), 7)]));
            assert_eq!(failures.len(), 1);
            assert_eq!(failures[0].agent_id, "bad");
            assert_eq!(failures[0].group, group);
            assert_eq!(failures[0].code, "invalid_data");
        }
    }

    #[test]
    fn unattributed_data_errors_still_fail_the_read() {
        let agents = ["a", "b"].map(|id| FleetAgent {
            computer: None,
            waiting_modules: Vec::new(),
            waiting_modules_known: false,
            agent_id: id.into(),
            supervisor_agent_id: None,
            reports_to: None,
            seat: None,
            workspace: None,
            project_id: None,
            project_name: None,
            project_roots: Vec::new(),
            working_root: None,
            harness: None,
            session: None,
            released_here: None,
            probe: false,
            start_status: None,
        });
        for heads in [agents.as_slice(), &[]] {
            let mut failures = Vec::new();
            let result = read_heads(heads, FleetGroup::Work, &mut failures, |heads| {
                if heads.len() != 1 {
                    return Err(rusqlite::Error::IntegralValueOutOfRange(0, i64::MAX));
                }
                Ok(BTreeMap::from([(heads[0].agent_id.clone(), 7)]))
            });
            assert!(matches!(
                result,
                Err(rusqlite::Error::IntegralValueOutOfRange(..))
            ));
            assert!(failures.is_empty());
        }
    }
}

//! Open work owned by one agent for `work.status`.
//!
//! A flow wakes its owner only when a worker needs it, so it needs to read the
//! owner's open work without reading any other agent's. The ownership rule is
//! the one `agent.details` and the campaign owner checks use: standalone items
//! the agent's sessions created or launched, plus slices of campaigns whose
//! owner session belongs to the same agent. The SQL lives here so the index
//! the plan uses is named beside the query that needs it.

use rusqlite::params;

use crate::{startup_indexes::OPEN_WORK_STATUS_CREATOR, AlfonsoCoreStore, CoreStoreError};

fn err(error: impl std::fmt::Display) -> CoreStoreError {
    CoreStoreError::new(error.to_string())
}

/// One open work item with its newest execution, for `work.status` to project.
#[derive(Debug, Clone)]
pub struct WorkStatusCandidate {
    pub work_id: String,
    pub title: String,
    pub campaign_id: Option<String>,
    pub campaign_role: Option<String>,
    pub background_task_id: Option<String>,
    pub task_state: Option<String>,
    pub session_id: Option<String>,
    pub parent_session_id: Option<String>,
    pub started_at_ms: Option<i64>,
    pub time_created_ms: Option<i64>,
    pub time_updated_ms: Option<i64>,
    pub work_item_created_at_ms: i64,
    pub work_item_updated_at_ms: i64,
    pub completed_at_ms: Option<i64>,
    pub finalized_at_ms: Option<i64>,
    pub progress_json: Option<String>,
    pub run_active: bool,
    pub run_queued: bool,
    pub worktree_json: Option<String>,
    pub terminal_reason: Option<String>,
    pub declaration_count: i64,
    pub has_result: bool,
}

/// The SQL that lists one owner's open work. `?1` is the owning `agent_id`.
///
/// Ownership comes from the same session set `agent.details` uses: the agent's
/// residence sessions, its bound head sessions, and every worker session those
/// launched. Standalone items join through the session that created them or the
/// task that launched them; slices join through the campaign their campaign id
/// names (`consult.caller_session`). Only items whose status is still open are returned; closed
/// (`done`, `cancelled`, `settled`) items are history, not work.
///
/// The owned-task arm uses `manager_task_work_status_owner_idx`. Once built,
/// `work_items_work_status_open_creator_idx` lets the created-by arm skip closed
/// creator history entirely. The campaign arm reuses `board_version_consult_owner_idx`.
/// Only unended running executions need run flags. Read their two flags in
/// SQLite so retained send bodies never leave the store. A heartbeat object
/// overrides the legacy active ID even if the object clears the ID.
pub const WORK_STATUS_SQL: &str = "
WITH RECURSIVE owner_sessions(session) AS (
  SELECT json_extract(residence_address_json,'$.session') FROM agent WHERE agent_id=?1
  UNION SELECT json_extract(residence_address_json,'$.lineage') FROM agent WHERE agent_id=?1
  UNION SELECT bound_session FROM session_scope WHERE agent_id=?1
  UNION SELECT t.session_id FROM manager_task t JOIN owner_sessions s ON t.parent_session_id=s.session
), owned_task_ids(background_task_id) AS (
  SELECT t.background_task_id FROM manager_task AS t INDEXED BY manager_task_work_status_owner_idx
    WHERE t.parent_session_id IN (SELECT session FROM owner_sessions) AND t.finalized_at IS NULL
  UNION
  SELECT w.task_id FROM session_scope h JOIN session_scope w ON w.parent_ref=h.scope_ref
    WHERE h.agent_id=?1 AND w.task_id IS NOT NULL
), owned_work_ids(id) AS (
  SELECT work_item_id FROM work_item_executions WHERE background_task_id IN (SELECT background_task_id FROM owned_task_ids)
  UNION SELECT id FROM work_items INDEXED BY work_items_work_status_open_creator_idx
    WHERE created_by IN (SELECT session FROM owner_sessions)
      AND status NOT IN ('done','cancelled','settled')
  UNION SELECT id FROM work_items WHERE campaign_id IN (
    SELECT consult_id FROM consult INDEXED BY board_version_consult_owner_idx WHERE caller_session IN (SELECT session FROM owner_sessions))
    AND campaign_id IS NOT NULL AND status NOT IN ('done','cancelled') AND status<>'settled'
), candidates AS (
 SELECT wi.id, wi.title, wi.campaign_id, wi.campaign_role,
       t.background_task_id, COALESCE(t.task_state,t.status_snapshot) AS state, t.session_id, t.parent_session_id,
       t.started_at, t.time_created, t.time_updated, wi.created_at AS item_created_at, wi.updated_at AS item_updated_at,
       t.completed_at, t.finalized_at,
       t.progress_json, t.worktree_json, t.terminal_reason,
       (SELECT COUNT(*) FROM manager_task_result r WHERE r.background_task_id=t.background_task_id
          AND r.snapshotted_at>=COALESCE(t.started_at,t.time_created)) AS declaration_count,
       EXISTS(SELECT 1 FROM manager_task_result r WHERE r.background_task_id=t.background_task_id
           AND r.snapshotted_at>=COALESCE(t.started_at,t.time_created)) AS has_result,
        CASE WHEN COALESCE(t.task_state,t.status_snapshot)='running'
             AND t.completed_at IS NULL AND t.finalized_at IS NULL THEN
          CASE WHEN t.substrate_run_archive_sha256 IS NOT NULL THEN t.substrate_run_scan_json
               ELSE t.substrate_run_json END
        END AS idle_run,
        CASE WHEN json_valid(h.run_observation_json) THEN
            CASE WHEN json_type(h.run_observation_json)='object' THEN
                json_type(h.run_observation_json,'$.active_run_id') IS 'text'
            END
        END AS observed_active
  FROM work_items wi
  LEFT JOIN work_item_executions x ON x.id=(
    SELECT nx.id FROM work_item_executions nx
     WHERE nx.work_item_id=wi.id ORDER BY nx.created_at DESC, nx.id DESC LIMIT 1)
  LEFT JOIN manager_task t ON t.background_task_id=x.background_task_id
   LEFT JOIN manager_task_run_heartbeat h ON h.background_task_id=t.background_task_id
     AND COALESCE(t.task_state,t.status_snapshot)='running'
     AND t.completed_at IS NULL AND t.finalized_at IS NULL
 WHERE wi.id IN (SELECT id FROM owned_work_ids)
   AND wi.type IN ('task','decision')
   AND wi.status NOT IN ('done','cancelled','settled')
    AND (x.id IS NOT NULL OR (wi.campaign_id IS NOT NULL AND wi.campaign_role GLOB 's[0-9]*'))
), runs AS (
 SELECT *, CASE WHEN json_valid(idle_run) THEN idle_run END AS run FROM candidates
), checked AS (
 SELECT *, CASE WHEN COALESCE(json_type(run,'$.active_run_id'),'null') IN ('null','text')
                 AND COALESCE(json_type(run,'$.queued_send_ids'),'array')='array'
                 AND NOT EXISTS(SELECT 1 FROM json_each(run,'$.queued_send_ids') WHERE type<>'text')
                THEN run END AS checked_run
 FROM runs
)
SELECT id, title, campaign_id, campaign_role, background_task_id, state, session_id, parent_session_id,
       started_at, time_created, time_updated, item_created_at, item_updated_at, completed_at, finalized_at,
       progress_json, worktree_json, terminal_reason, declaration_count, has_result,
       COALESCE(observed_active, json_type(checked_run,'$.active_run_id') IS 'text'),
       COALESCE(json_array_length(checked_run,'$.queued_send_ids') > 0, 0)
  FROM checked
";

impl AlfonsoCoreStore {
    /// Every open work item owned by `agent`, with its newest execution.
    ///
    /// The caller derives the per-item state (`running`, `waiting_on_ask`,
    /// `idle`, `paused`, `queued`, `delivered_unsettled`, `ended`) from the same
    /// predicates `work show` and the idle-mason watchdog use; this read only
    /// supplies the rows those predicates need.
    pub fn work_status_candidates(
        &self,
        agent: &str,
    ) -> Result<Vec<WorkStatusCandidate>, CoreStoreError> {
        self.with_read(|conn| {
            let sql = OPEN_WORK_STATUS_CREATOR.sql(conn, WORK_STATUS_SQL)?;
            let mut statement = conn.prepare_cached(&sql)?;
            let rows = statement.query_map(params![agent], |row| {
                Ok(WorkStatusCandidate {
                    work_id: row.get(0)?,
                    title: row.get(1)?,
                    campaign_id: row.get(2)?,
                    campaign_role: row.get(3)?,
                    background_task_id: row.get(4)?,
                    task_state: row.get(5)?,
                    session_id: row.get(6)?,
                    parent_session_id: row.get(7)?,
                    started_at_ms: row.get(8)?,
                    time_created_ms: row.get(9)?,
                    time_updated_ms: row.get(10)?,
                    work_item_created_at_ms: row.get(11)?,
                    work_item_updated_at_ms: row.get(12)?,
                    completed_at_ms: row.get(13)?,
                    finalized_at_ms: row.get(14)?,
                    progress_json: row.get(15)?,
                    worktree_json: row.get(16)?,
                    terminal_reason: row.get(17)?,
                    declaration_count: row.get(18)?,
                    has_result: row.get(19)?,
                    run_active: row.get(20)?,
                    run_queued: row.get(21)?,
                })
            })?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
        })
        .map_err(err)
    }

    /// Every session that owns one work item, by the same arms `work.status`
    /// uses, narrowed to sessions instead of agents: the session that created
    /// it, the parent session of any execution linked to it, and the owner of
    /// the campaign it belongs to (`consult.caller_session`). An unknown item has no owners.
    pub fn work_item_owner_sessions(&self, item_id: &str) -> Result<Vec<String>, CoreStoreError> {
        self.with_read(|conn| {
            let mut statement = conn.prepare(
                "SELECT created_by FROM work_items WHERE id=?1
                 UNION SELECT t.parent_session_id FROM work_item_executions x
                   JOIN manager_task t ON t.background_task_id=x.background_task_id
                   WHERE x.work_item_id=?1
                 UNION SELECT c.caller_session FROM consult c
                   JOIN work_items wi ON wi.campaign_id=c.consult_id WHERE wi.id=?1",
            )?;
            let rows =
                statement.query_map(params![item_id], |row| row.get::<_, Option<String>>(0))?;
            let mut sessions = Vec::new();
            for row in rows {
                if let Some(session) = row?.filter(|session| !session.is_empty()) {
                    sessions.push(session);
                }
            }
            Ok(sessions)
        })
        .map_err(err)
    }

    /// Whether one work item belongs to the registry agent behind `session`.
    ///
    /// The agent is the one whose residence session or lineage is `session`,
    /// or whose head scope is bound to it. The item is that agent's by the same
    /// arms `work.status` uses: it was created by, launched from, or is a slice
    /// of a campaign owned by one of the agent's sessions (residence session,
    /// lineage, bound head session, and the worker sessions those launched),
    /// or one of its executions ran under a worker scope whose parent is the
    /// agent's head scope. This is how a head that came back in a new session
    /// is still recognised as the owner of the work its earlier session
    /// started. A session no agent claims owns nothing here.
    pub fn work_item_owned_by_agent_of_session(
        &self,
        item_id: &str,
        session: &str,
    ) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "WITH RECURSIVE caller_agents(agent_id) AS (
                   SELECT agent_id FROM agent
                     WHERE json_extract(residence_address_json,'$.session')=?2
                        OR json_extract(residence_address_json,'$.lineage')=?2
                   UNION SELECT agent_id FROM session_scope
                     WHERE kind='head' AND bound_session=?2 AND agent_id IS NOT NULL
                 ), owner_sessions(session) AS (
                   SELECT json_extract(residence_address_json,'$.session') FROM agent
                     WHERE agent_id IN (SELECT agent_id FROM caller_agents)
                   UNION SELECT json_extract(residence_address_json,'$.lineage') FROM agent
                     WHERE agent_id IN (SELECT agent_id FROM caller_agents)
                   UNION SELECT bound_session FROM session_scope
                     WHERE agent_id IN (SELECT agent_id FROM caller_agents)
                   UNION SELECT t.session_id FROM manager_task t
                     JOIN owner_sessions s ON t.parent_session_id=s.session
                 ), owned_task_ids(background_task_id) AS (
                   SELECT background_task_id FROM manager_task
                     WHERE parent_session_id IN (SELECT session FROM owner_sessions)
                   UNION SELECT w.task_id FROM session_scope h
                     JOIN session_scope w ON w.parent_ref=h.scope_ref
                     WHERE h.agent_id IN (SELECT agent_id FROM caller_agents) AND w.task_id IS NOT NULL
                 )
                 SELECT EXISTS(SELECT 1 FROM work_item_executions
                     WHERE work_item_id=?1
                       AND background_task_id IN (SELECT background_task_id FROM owned_task_ids))
                   OR EXISTS(SELECT 1 FROM work_items
                     WHERE id=?1 AND created_by IN (SELECT session FROM owner_sessions))
                   OR EXISTS(SELECT 1 FROM work_items wi JOIN consult c ON c.consult_id=wi.campaign_id
                     WHERE wi.id=?1 AND c.caller_session IN (SELECT session FROM owner_sessions))",
                params![item_id, session],
                |row| row.get::<_, bool>(0),
            )
        })
        .map_err(err)
    }
}

/// Fixtures for the `work.status` tests in prefrontal-core-module. They write
/// rows directly, so they exist only in test-support builds.
#[cfg(feature = "test-support")]
impl AlfonsoCoreStore {
    /// Test helper: register one live head scope for `work.status` head tests.
    pub fn work_status_test_insert_head_scope(
        &self,
        scope_ref: &str,
        epoch: u64,
        agent: &str,
        session: &str,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "INSERT INTO session_scope(scope_ref,scope_epoch,kind,agent_id,bound_session,harness,removed_at,created_at,updated_at) VALUES(?1,?2,'head',?3,?4,'opencode',NULL,1,1)",
                rusqlite::params![scope_ref, epoch as i64, agent, session],
            )?;
            Ok(())
        })
        .map_err(err)
    }

    /// Test helper: seed the six `work.status` states for one agent.
    pub fn work_status_test_seed_states(&self) -> Result<(), CoreStoreError> {
        self.with_board_write_for_test(|conn| {
            conn.execute("INSERT OR IGNORE INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES('details-local','local','local')", [])?;
            let machine: String = conn.query_row("SELECT machine_id FROM machine_binding WHERE binding_kind='local' LIMIT 1", [], |r| r.get(0))?;
            conn.execute("INSERT INTO agent(agent_id, name, tag, role, residence_machine_id, residence_harness, residence_address_json, residence_epoch, residence_state, created_at_ms, updated_at_ms) VALUES('agent_state','agent_state','fixture','assistant',?1,'opencode',?2,0,'live',100,100)", rusqlite::params![machine, r#"{"server":"server","session":"head-state","version":1}"#])?;
            // running: live run, recent start, no ask, not paused.
            conn.execute("INSERT INTO manager_task(background_task_id,parent_session_id,session_id,description,substrate,task_state,status_snapshot,time_created,time_updated,started_at) VALUES('bg_running','head-state','session-bg_running','Running work','opencode','running','running',1000,1000,1000)", [])?;
            conn.execute("INSERT INTO work_items(id,type,title,description,status,created_by,created_at,updated_at) VALUES('wi_running','task','Running','Running','in_progress','head-state',1000,1000)", [])?;
            conn.execute("INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at,origin_directory) VALUES('x_running','wi_running','bg_running',1000,'/fixture')", [])?;
            // queued: a slice minted but never launched.
            conn.execute("INSERT INTO consult(consult_id,consult_kind,caller_kind,caller_session,caller_directory,prompt_json,resolved_scope_json,phase,phase_epoch,round,created_at,updated_at,caller_origin_dir,caller_project_id,caller_project_id_provisional) VALUES('ct_state','verdict','primary','head-state','/fixture','{}','{}','classify',0,-1,1000,1000,'/fixture','project_fixture',0)", [])?;
            conn.execute("INSERT INTO work_items(id,type,title,description,status,created_by,created_at,updated_at,campaign_id,campaign_role) VALUES('wi_queued','task','Queued slice','Queued slice','open','head-state',1000,1000,'ct_state','s1')", [])?;
            // paused: a running worker the owner holds.
            conn.execute("INSERT INTO manager_task(background_task_id,parent_session_id,session_id,description,substrate,task_state,status_snapshot,time_created,time_updated,started_at) VALUES('bg_paused','head-state','session-bg_paused','Paused work','broca','running','running',1000,1000,1000)", [])?;
            conn.execute("INSERT INTO work_items(id,type,title,description,status,created_by,created_at,updated_at) VALUES('wi_paused','task','Paused','Paused','in_progress','head-state',1000,1000)", [])?;
            conn.execute("INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at,origin_directory) VALUES('x_paused','wi_paused','bg_paused',1000,'/fixture')", [])?;
            // waiting_on_ask: a running worker with its own open ask.
            conn.execute("INSERT INTO manager_task(background_task_id,parent_session_id,session_id,description,substrate,task_state,status_snapshot,time_created,time_updated,started_at) VALUES('bg_asking','head-state','session-bg_asking','Asking work','opencode','running','running',1000,1000,1000)", [])?;
            conn.execute("INSERT INTO work_items(id,type,title,description,status,created_by,created_at,updated_at) VALUES('wi_asking','task','Asking','Asking','in_progress','head-state',1000,1000)", [])?;
            conn.execute("INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at,origin_directory) VALUES('x_asking','wi_asking','bg_asking',1000,'/fixture')", [])?;
            conn.execute("INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,task_id,question,options_json,blocking,asked_at) VALUES('ask_state_open','parent_session','session-bg_asking','bg_asking','Which file?','[]',1,1500)", [])?;
            // delivered_unsettled: a completed execution with a result nobody settled.
            conn.execute("INSERT INTO manager_task(background_task_id,parent_session_id,session_id,description,substrate,task_state,status_snapshot,time_created,time_updated,started_at,completed_at) VALUES('bg_delivered','head-state','session-bg_delivered','Delivered work','opencode','completed','completed',1000,2000,1000,2000)", [])?;
            conn.execute("INSERT INTO work_items(id,type,title,description,status,created_by,created_at,updated_at) VALUES('wi_delivered','task','Delivered','Delivered','in_progress','head-state',1000,1000)", [])?;
            conn.execute("INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at,origin_directory) VALUES('x_delivered','wi_delivered','bg_delivered',1000,'/fixture')", [])?;
            conn.execute("INSERT INTO manager_task_result(background_task_id,declaration_ordinal,result_text,snapshotted_at,source_session_id) VALUES('bg_delivered',1,'<alfonso_background_result>{\"status\":\"completed\"}</alfonso_background_result>',1500,'session-bg_delivered')", [])?;
            // idle: a running mason with no active run, quiet for over fifteen minutes.
            conn.execute("INSERT INTO manager_task(background_task_id,parent_session_id,session_id,description,substrate,task_state,status_snapshot,time_created,time_updated,started_at,agent) VALUES('bg_idle','head-state','session-bg_idle','Idle work','broca','running','running',1000,1000,1000,'mason')", [])?;
            conn.execute("INSERT INTO work_items(id,type,title,description,status,created_by,created_at,updated_at) VALUES('wi_idle','task','Idle','Idle','in_progress','head-state',1000,1000)", [])?;
            conn.execute("INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at,origin_directory) VALUES('x_idle','wi_idle','bg_idle',1000,'/fixture')", [])?;
            Ok(())
        })?;
        self.record_task_pause("bg_paused", "head-state", "owner hold", None, 1000)?;
        Ok(())
    }

    /// Test helper: seed open items for one agent (`agent_ended`) whose latest
    /// execution has ended and finalized. That exercises the unsettled-delivery
    /// check without confusing a finalized execution for live work.
    pub fn work_status_test_seed_ended(&self) -> Result<(), CoreStoreError> {
        self.with_board_write_for_test(|conn| {
            conn.execute("INSERT OR IGNORE INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES('details-local','local','local')", [])?;
            let machine: String = conn.query_row("SELECT machine_id FROM machine_binding WHERE binding_kind='local' LIMIT 1", [], |r| r.get(0))?;
            conn.execute("INSERT INTO agent(agent_id, name, tag, role, residence_machine_id, residence_harness, residence_address_json, residence_epoch, residence_state, created_at_ms, updated_at_ms) VALUES('agent_ended','agent_ended','fixture','assistant',?1,'opencode',?2,0,'live',100,100)", rusqlite::params![machine, r#"{"server":"server","session":"head-ended","version":1}"#])?;
            let item = |work_id: &str,
                            task_id: &str,
                            created_at: i64,
                            columns: &str,
                            values: &str|
             -> rusqlite::Result<()> {
                conn.execute(&format!("INSERT INTO manager_task(background_task_id,parent_session_id,session_id,description,substrate,time_created,{columns}) VALUES(?1,'head-ended',?2,'Ended work','opencode',?3,{values})"), rusqlite::params![task_id, format!("session-{task_id}"), created_at])?;
                conn.execute("INSERT OR IGNORE INTO work_items(id,type,title,description,status,created_by,created_at,updated_at) VALUES(?1,'task',?1,?1,'in_progress','head-ended',1000,1000)", [work_id])?;
                conn.execute("INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at,origin_directory) VALUES(?1,?2,?3,?4,'/fixture')", rusqlite::params![format!("x_{task_id}"), work_id, task_id, created_at])?;
                Ok(())
            };
            // Cancelled by its owner, never declared, finalized.
            item("wi_cancelled", "bg_cancelled", 1000, "task_state,status_snapshot,time_updated,started_at,completed_at,finalized_at,terminal_reason", "'cancelled','cancelled',1300,1000,1200,1300,'cancelled'")?;
            // Failed before it ever started, the shape a launch timeout leaves.
            item("wi_error", "bg_error", 1000, "task_state,status_snapshot,time_updated,completed_at,finalized_at,terminal_reason", "'error','error',1400,1400,1500,'launch_unbound_timeout'")?;
            // Completed without a declaration: nothing to review.
            item("wi_bare", "bg_bare", 1000, "task_state,status_snapshot,time_updated,started_at,completed_at,finalized_at,terminal_reason", "'completed','completed',1700,1000,1600,1700,'completed'")?;
            // Completed with a declaration from this run, finalized, item still open.
            item("wi_declared", "bg_declared", 1000, "task_state,status_snapshot,time_updated,started_at,completed_at,finalized_at,terminal_reason", "'completed','completed',2100,1000,2000,2100,'completed'")?;
            conn.execute("INSERT INTO manager_task_result(background_task_id,declaration_ordinal,result_text,snapshotted_at,source_session_id) VALUES('bg_declared',1,'<alfonso_background_result>{\"status\":\"completed\"}</alfonso_background_result>',1900,'session-bg_declared')", [])?;
            // Revived: an older cancelled execution, then a newer running one.
            item("wi_revived", "bg_revived_old", 900, "task_state,status_snapshot,time_updated,started_at,completed_at,finalized_at,terminal_reason", "'cancelled','cancelled',950,900,940,950,'cancelled'")?;
            item("wi_revived", "bg_revived_new", 1100, "task_state,status_snapshot,time_updated,started_at", "'running','running',1100,1100")?;
            Ok(())
        })
    }

    /// Test helper: seed the rows behind the pinned sample in
    /// `test-vectors/work-status-v1/reply.json`, owned by `agent_vector`: one
    /// running standalone item, one slice with an unsettled delivery and one
    /// standalone item whose only execution was cancelled.
    pub fn work_status_test_seed_vector(&self) -> Result<(), CoreStoreError> {
        self.with_board_write_for_test(|conn| {
            conn.execute("INSERT OR IGNORE INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES('details-local','local','local')", [])?;
            let machine: String = conn.query_row("SELECT machine_id FROM machine_binding WHERE binding_kind='local' LIMIT 1", [], |r| r.get(0))?;
            conn.execute("INSERT INTO agent(agent_id, name, tag, role, residence_machine_id, residence_harness, residence_address_json, residence_epoch, residence_state, created_at_ms, updated_at_ms) VALUES('agent_vector','agent_vector','fixture','assistant',?1,'opencode',?2,0,'live',100,100)", rusqlite::params![machine, r#"{"server":"server","session":"head-vector","version":1}"#])?;
            conn.execute("INSERT INTO manager_task(background_task_id,parent_session_id,session_id,description,substrate,task_state,status_snapshot,time_created,time_updated,started_at,progress_json) VALUES('bg_vector_running','head-vector','session-bg_vector_running','Running','opencode','running','running',1699999900000,1699999990000,1699999900000,'{\"lastMessageAt\":1699999990000}')", [])?;
            conn.execute("INSERT INTO work_items(id,type,title,description,status,created_by,created_at,updated_at) VALUES('wi_running','task','Port the timeline cursor','Port the timeline cursor','in_progress','head-vector',1699999900000,1699999900000)", [])?;
            conn.execute("INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at,origin_directory) VALUES('x_vector_running','wi_running','bg_vector_running',1699999900000,'/fixture')", [])?;
            conn.execute("INSERT INTO consult(consult_id,consult_kind,caller_kind,caller_session,caller_directory,prompt_json,resolved_scope_json,phase,phase_epoch,round,created_at,updated_at,caller_origin_dir,caller_project_id,caller_project_id_provisional) VALUES('ct_demo','verdict','primary','head-vector','/fixture','{}','{}','classify',0,-1,1699999800000,1699999800000,'/fixture','project_fixture',0)", [])?;
            conn.execute("INSERT INTO manager_task(background_task_id,parent_session_id,session_id,description,substrate,task_state,status_snapshot,time_created,time_updated,started_at,completed_at,progress_json,terminal_reason) VALUES('bg_vector_slice','head-vector','session-bg_vector_slice','Slice','opencode','completed','completed',1699999800000,1699999950000,1699999800000,1699999950000,'{\"lastMessageAt\":1699999950000}','completed')", [])?;
            conn.execute("INSERT INTO work_items(id,type,title,description,status,created_by,created_at,updated_at,campaign_id,campaign_role) VALUES('wi_slice','task','Slice one','Slice one','in_progress','head-vector',1699999800000,1699999800000,'ct_demo','s1')", [])?;
            conn.execute("INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at,origin_directory) VALUES('x_vector_slice','wi_slice','bg_vector_slice',1699999800000,'/fixture')", [])?;
            conn.execute("INSERT INTO manager_task_result(background_task_id,declaration_ordinal,result_text,snapshotted_at,source_session_id) VALUES('bg_vector_slice',1,'<alfonso_background_result>{\"status\":\"completed\"}</alfonso_background_result>',1699999940000,'session-bg_vector_slice')", [])?;
            conn.execute("INSERT INTO manager_task(background_task_id,parent_session_id,session_id,description,substrate,task_state,status_snapshot,time_created,time_updated,started_at,completed_at,finalized_at,progress_json,terminal_reason) VALUES('bg_vector_ended','head-vector','session-bg_vector_ended','Ended','opencode','cancelled','cancelled',1699999700000,1699999760000,1699999700000,1699999760000,1699999761000,'{\"lastMessageAt\":1699999750000}','cancelled')", [])?;
            conn.execute("INSERT INTO work_items(id,type,title,description,status,created_by,created_at,updated_at) VALUES('wi_ended','task','Retire the legacy importer','Retire the legacy importer','in_progress','head-vector',1699999700000,1699999700000)", [])?;
            conn.execute("INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at,origin_directory) VALUES('x_vector_ended','wi_ended','bg_vector_ended',1699999700000,'/fixture')", [])?;
            Ok(())
        })
    }
}

#[cfg(any(test, feature = "test-support"))]
impl AlfonsoCoreStore {
    /// Test helper: the `EXPLAIN QUERY PLAN` for the owner-filtered read, so
    /// the indexed-per-owner gate can name the indexes the plan uses without
    /// reaching into the store's private read path from another crate.
    pub fn work_status_explain_for_tests(
        &self,
        agent: &str,
    ) -> Result<Vec<String>, CoreStoreError> {
        self.with_read(|conn| {
            let sql = OPEN_WORK_STATUS_CREATOR.sql(conn, WORK_STATUS_SQL)?;
            conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                .query_map([agent], |row| row.get(3))?
                .collect()
        })
        .map_err(err)
    }
}

#[cfg(test)]
#[path = "work_status_tests.rs"]
mod tests;

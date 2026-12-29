//! Process-local background-owner checkpoints. Source commits invalidate their
//! readers through the post-commit feed without writing checkpoint rows.
//! Independent SQLite connections publish nothing; boot and ten-minute repair
//! passes cover operator scripts and direct SQL outside the store writer.

use std::sync::{Arc, Mutex};

use crate::{
    change_feed::{ChangeFeed, ChangeSubscription, ChangeWaker},
    inbox::InboxTarget,
    AlfonsoCoreStore, CoreStoreError,
};

pub const SAFETY_SWEEP_MS: i64 = 10 * 60_000;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum PassOwner {
    Inbox,
    Consult,
    Provider,
    DeferredMaintenance,
    WorktreeMaintenance,
    Candidacy,
    PromoteQueued,
    BoardSubscriptions,
    Flow,
    LateResults,
    CampaignMaintenance,
    RoutingReport,
    QueuedLaunch,
    RoomFanout,
}

impl PassOwner {
    pub const ALL: [Self; 14] = [
        Self::Inbox,
        Self::Consult,
        Self::Provider,
        Self::DeferredMaintenance,
        Self::WorktreeMaintenance,
        Self::Candidacy,
        Self::PromoteQueued,
        Self::BoardSubscriptions,
        Self::Flow,
        Self::LateResults,
        Self::RoutingReport,
        Self::QueuedLaunch,
        Self::CampaignMaintenance,
        Self::RoomFanout,
    ];

    pub const fn name(self) -> &'static str {
        match self {
            Self::Inbox => "inbox",
            Self::Consult => "consult",
            Self::Provider => "provider",
            Self::DeferredMaintenance => "deferred_maintenance",
            Self::WorktreeMaintenance => "worktree_maintenance",
            Self::Candidacy => "candidacy",
            Self::PromoteQueued => "promote_queued",
            Self::BoardSubscriptions => "board_subscriptions",
            Self::Flow => "flow",
            Self::LateResults => "late_results",
            Self::RoutingReport => "routing_report",
            Self::QueuedLaunch => "queued_launch",
            Self::CampaignMaintenance => "campaign_maintenance",
            Self::RoomFanout => "room_post_fanout",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PassCheckpoint {
    pub revision: i64,
    pub processed_revision: i64,
    pub next_due_ms: Option<i64>,
    pub input_pending_since_ms: Option<i64>,
    pub last_finished_ms: Option<i64>,
    pub lifecycle: PassLifecycle,
    pub completions: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PassLifecycle {
    NotStarted,
    Running { started_ms: i64 },
    Exited { completed_passes: u64 },
}

impl PassCheckpoint {
    pub fn due(self, now: i64) -> bool {
        self.revision != self.processed_revision || self.next_due_ms.is_some_and(|at| at <= now)
    }
}

struct MemoryOwner {
    checkpoint: Mutex<PassCheckpoint>,
    waker: Mutex<Option<ChangeWaker>>,
    safety_waker: Mutex<Option<ChangeWaker>>,
    track_input_age: bool,
}

impl MemoryOwner {
    fn changed(&self) {
        let mut checkpoint = self.checkpoint.lock().unwrap_or_else(|e| e.into_inner());
        checkpoint.revision += 1;
        let first_pending = self.track_input_age && checkpoint.input_pending_since_ms.is_none();
        if first_pending {
            checkpoint.input_pending_since_ms = Some(crate::now_ms());
        }
        drop(checkpoint);
        self.wake_owner();
        if first_pending {
            self.wake_safety();
        }
    }

    fn wake_owner(&self) {
        let wake = self.waker.lock().unwrap_or_else(|e| e.into_inner()).clone();
        if let Some(wake) = wake {
            wake();
        }
    }

    fn wake_safety(&self) {
        let wake = self
            .safety_waker
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if let Some(wake) = wake {
            wake();
        }
    }
}

/// Keeps the in-memory owner status current, including cancellation or unwind.
pub struct ActivePassOwner(Arc<MemoryOwner>);

impl Drop for ActivePassOwner {
    fn drop(&mut self) {
        let mut state = self.0.checkpoint.lock().unwrap_or_else(|e| e.into_inner());
        state.lifecycle = PassLifecycle::Exited {
            completed_passes: state.completions,
        };
        drop(state);
        self.0.wake_safety();
    }
}

thread_local! {
    /// The owner whose pass is making the writes on this thread, if any
    /// (`with_own_pass_writes`).
    static WRITING_OWNER: std::cell::Cell<Option<PassOwner>> = const { std::cell::Cell::new(None) };
}

/// Run `write` so that the commits it makes are not new input for `owner`'s
/// own pass. Other owners still see them.
///
/// A pass that writes one of its own input tables would otherwise run once
/// more as soon as it finished, only to find nothing to do: the campaign lease
/// pass renews leases in `campaign`, which it also reads. Only commits made on
/// this thread while `write` runs are left out. The store publishes a commit
/// on the thread that made it, before that call returns, so a commit by any
/// other caller still counts.
pub fn with_own_pass_writes<T>(owner: PassOwner, write: impl FnOnce() -> T) -> T {
    struct Restore(Option<PassOwner>);
    impl Drop for Restore {
        fn drop(&mut self) {
            WRITING_OWNER.with(|writing| writing.set(self.0));
        }
    }
    let _restore = Restore(WRITING_OWNER.with(|writing| writing.replace(Some(owner))));
    write()
}

pub(crate) struct BackgroundPasses {
    owners: Vec<Arc<MemoryOwner>>,
    subscriptions: Mutex<Vec<ChangeSubscription>>,
}

impl Default for BackgroundPasses {
    fn default() -> Self {
        Self {
            owners: PassOwner::ALL
                .iter()
                .map(|owner| {
                    Arc::new(MemoryOwner {
                        checkpoint: Mutex::new(PassCheckpoint {
                            revision: 0,
                            processed_revision: -1,
                            next_due_ms: None,
                            input_pending_since_ms: None,
                            last_finished_ms: None,
                            lifecycle: PassLifecycle::NotStarted,
                            completions: 0,
                        }),
                        waker: Mutex::new(None),
                        safety_waker: Mutex::new(None),
                        track_input_age: matches!(owner, PassOwner::Inbox | PassOwner::RoomFanout),
                    })
                })
                .collect(),
            subscriptions: Mutex::new(Vec::new()),
        }
    }
}

impl BackgroundPasses {
    fn owner(&self, owner: PassOwner) -> &Arc<MemoryOwner> {
        &self.owners[PassOwner::ALL
            .iter()
            .position(|candidate| *candidate == owner)
            .unwrap()]
    }

    pub(crate) fn watch(&self, feed: &ChangeFeed) {
        let mut subscriptions = self.subscriptions.lock().unwrap_or_else(|e| e.into_inner());
        for owner in PassOwner::ALL {
            if owner.input_tables().is_empty() {
                continue;
            }
            let subscription = feed.subscribe(Some(owner.input_tables()));
            let state = Arc::clone(self.owner(owner));
            subscription.set_waker(Arc::new(move || {
                if WRITING_OWNER.with(std::cell::Cell::get) != Some(owner) {
                    state.changed();
                }
            }));
            subscriptions.push(subscription);
        }
    }
}

impl AlfonsoCoreStore {
    /// A table notification need not reload every owned campaign document.
    /// Keep foreign owners eligible for the process-liveness check, and select
    /// our own leases only when their lease needs attention. Only live followers
    /// have leases to maintain.
    pub fn campaign_maintenance_due_ids(
        &self,
        owner: &str,
        now: i64,
        renew_ahead_ms: i64,
    ) -> Result<Vec<String>, CoreStoreError> {
        self.with_read(|c| {
            c.prepare(CAMPAIGN_MAINTENANCE_DUE_IDS_SQL)?
                .query_map(rusqlite::params![owner, now, renew_ahead_ms], |r| r.get(0))?
                .collect()
        })
    }

    pub fn campaign_maintenance_next_action_at(
        &self,
        owner: &str,
        now: i64,
        renew_ahead_ms: i64,
    ) -> Result<Option<i64>, CoreStoreError> {
        self.with_read(|c| {
            c.query_row(
                &crate::startup_indexes::CONSULT_FIRE
                    .sql(c, CAMPAIGN_MAINTENANCE_NEXT_ACTION_SQL)?,
                rusqlite::params![owner, now, renew_ahead_ms],
                |r| r.get(0),
            )
        })
    }
}

pub(crate) const CAMPAIGN_MAINTENANCE_DUE_IDS_SQL: &str =
    "SELECT c.consult_id FROM consult c CROSS JOIN campaign cp ON cp.campaign_id=c.consult_id AND cp.archived_at IS NULL
     WHERE c.consult_kind='spec' AND c.phase NOT IN ('done','failed','superseded')
       AND NOT EXISTS(SELECT 1 FROM consult_pause p WHERE p.consult_id=c.consult_id AND p.resumed_at IS NULL)
       AND (cp.lease_owner_id IS NOT ?1 OR cp.lease_expires_at IS NULL OR cp.lease_expires_at<=?2+?3)
     ORDER BY +c.consult_id";

/// Earliest spec lease renewal. CROSS JOIN starts from live consults instead
/// of reading every campaign row ever stored, finished ones included. The
/// covering index, once prepared, holds `fire_state` so the read can skip the
/// consult row's prompt.
pub(crate) const CAMPAIGN_MAINTENANCE_NEXT_ACTION_SQL: &str =
            "SELECT MIN(due) FROM (
               SELECT CASE WHEN cp.lease_owner_id=?1 THEN cp.lease_expires_at-?3 ELSE COALESCE(cp.lease_expires_at,?2) END AS due
                 FROM consult ct INDEXED BY consult_live_fire_state CROSS JOIN campaign cp ON ct.consult_id=cp.campaign_id AND cp.archived_at IS NULL
                  WHERE ct.consult_kind='spec' AND ct.phase NOT IN ('done','failed','superseded')
                   AND ct.fire_state='ready'
                   AND (ct.phase='dispatch' OR NOT EXISTS(SELECT 1 FROM spec_draft_snapshot s WHERE s.consult_id=ct.consult_id)
                     OR (SELECT count(*) FROM campaign_role_pin p WHERE p.campaign_id=ct.consult_id AND p.role_id IN ('spec.gather','spec.member','spec.aggregator'))=3)
                    AND NOT EXISTS(SELECT 1 FROM consult_pause p WHERE p.consult_id=ct.consult_id AND p.resumed_at IS NULL))";

impl AlfonsoCoreStore {
    /// In-pass reuse follows the store writer's inbox inputs, including the
    /// explicit signals for activity and catalog changes. A raw SQLite writer
    /// does not publish to the feed. The pending-row cache separately checks
    /// for outside commits; the owner also scans every ten minutes without a wake.
    pub fn inbox_pass_read_revision(&self) -> Option<(u64, i64)> {
        Some((
            self.change_feed().inbox_input_revision()?,
            self.background_pass_checkpoint(PassOwner::Inbox)
                .ok()?
                .revision,
        ))
    }

    pub fn background_pass_checkpoint(
        &self,
        owner: PassOwner,
    ) -> Result<PassCheckpoint, CoreStoreError> {
        Ok(*self
            .background_passes
            .owner(owner)
            .checkpoint
            .lock()
            .unwrap_or_else(|e| e.into_inner()))
    }

    /// An external input names no particular reader, so invalidate every
    /// parked inbox target as well as waking the pass.
    pub fn background_pass_changed(&self, owner: PassOwner) -> Result<(), CoreStoreError> {
        if owner == PassOwner::Inbox {
            self.change_feed().mark_inbox_changed(None);
        }
        self.background_passes.owner(owner).changed();
        Ok(())
    }

    pub fn inbox_changed_for(&self, target: &InboxTarget) {
        self.change_feed().mark_inbox_changed(Some(target));
        self.background_passes.owner(PassOwner::Inbox).changed();
    }

    /// Wake selection without marking heads. Workers are never parked, and
    /// parked heads compare their own bound session's activity in memory.
    pub fn wake_inbox_pass(&self) {
        self.background_passes.owner(PassOwner::Inbox).changed();
    }

    pub fn background_pass_set_waker(&self, owner: PassOwner, waker: ChangeWaker) {
        *self
            .background_passes
            .owner(owner)
            .waker
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(waker);
    }

    pub fn background_pass_set_safety_waker(&self, owner: PassOwner, waker: ChangeWaker) {
        *self
            .background_passes
            .owner(owner)
            .safety_waker
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(waker);
    }

    pub fn background_pass_started(&self, owner: PassOwner, now: i64) -> ActivePassOwner {
        let owner = Arc::clone(self.background_passes.owner(owner));
        owner
            .checkpoint
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .lifecycle = PassLifecycle::Running { started_ms: now };
        owner.wake_safety();
        ActivePassOwner(owner)
    }

    /// Never acknowledge inputs which arrived while the pass was running.
    pub fn background_pass_finished(
        &self,
        owner: PassOwner,
        captured: PassCheckpoint,
        next_due_ms: Option<i64>,
        finished_ms: i64,
    ) -> Result<bool, CoreStoreError> {
        let owner = self.background_passes.owner(owner);
        let mut checkpoint = owner.checkpoint.lock().unwrap_or_else(|e| e.into_inner());
        // A safety pass and its owner can overlap. An older reader must not
        // replace a deadline already recorded by the first completed pass.
        if checkpoint.completions != captured.completions {
            return Ok(false);
        }
        // A known clock must remain armed even if a newer input needs another
        // pass. Updating the clock does not acknowledge that newer revision.
        checkpoint.next_due_ms = next_due_ms;
        checkpoint.last_finished_ms = Some(finished_ms);
        checkpoint.completions += 1;
        let acknowledged = checkpoint.revision == captured.revision;
        if acknowledged {
            checkpoint.processed_revision = captured.revision;
            checkpoint.input_pending_since_ms = None;
        }
        drop(checkpoint);
        owner.wake_owner();
        owner.wake_safety();
        Ok(acknowledged)
    }
}

/// Physical inputs of inbox admission, currentness, release and receipt
/// recovery. Stores with replicated agent identity observe
/// `agent_identity_replica_agent`, `agent_residence` and `agent_runtime`;
/// `agent` is a read-only view there. Older fixtures use a real `agent` table.
const INBOX_INPUTS: &[&str] = &[
    "inbox_attempt",
    "inbox_attempt_member",
    "inbox_claim_block",
    "inbox_dnd_interval",
    "inbox_dnd_layer",
    "inbox_move_hold_claim",
    "inbox_fold_post",
    "inbox_item",
    "inbox_receipt",
    "inbox_release",
    "inbox_release_member",
    "inbox_target_refusal",
    "inbox_follow_up_cutoff",
    "agent",
    "agent_identity_replica_agent",
    "agent_move_freeze",
    "agent_move_incoming",
    "agent_move_tombstone",
    "agent_residence",
    "agent_runtime",
    "agent_placement",
    "entorhinal_residence",
    "wake_policy",
    "ask_requests",
    "manager_task_pause",
    "manager_task",
    "runner_head_binding",
    "runner_head_delivery_refusals",
    "runner_head_first_send",
    "session_scope",
    // `runner_head_observation` is deliberately absent: its intake cursor
    // changes with every streamed frame. `record_runner_head_observation`
    // signals the inbox itself when a field other than the cursor changes.
    "campaign",
    "primary_session_evidence",
    "work_graph_mint",
    "work_item_executions",
    "work_items",
    "wake_fire",
    "effect_intent",
    "effect_intent_tombstone",
    "flow_instance",
    "flow_instance_admitted_version",
    "flow_package",
    "flow_template_instance",
    // The heartbeat writer signals when it changes the run facts the inbox
    // uses, rather than waking the inbox for every control frame or poll.
    "module_config",
    "awaited_work",
    "tool_permission_notice",
    "peer_messages",
    "room_events",
    "room_hub_store",
    "room_members",
    "room_residence_alias",
    "rooms",
];

impl PassOwner {
    pub fn input_tables(self) -> &'static [&'static str] {
        match self {
            Self::Inbox => INBOX_INPUTS,
            Self::Consult => CONSULT_INPUTS,
            Self::CampaignMaintenance => CAMPAIGN_MAINTENANCE_INPUTS,
            Self::RoomFanout => crate::room_hub::RoomHubPass::PostFanout.input_tables(),
            _ => &[],
        }
    }
}

/// Consult, verdict, spec and campaign phase-driver inputs. Physical identity
/// tables cover stores where `agent` is a view. Owner checkpoints remain in
/// memory and are deliberately not inputs. Task heartbeat and report-retry
/// hydration is used by status views, not by phase-transition decisions.
const CONSULT_INPUTS: &[&str] = &[
    "consult",
    "consult_pause",
    "consult_pause_attempt",
    "llm_attempt",
    "classify_attempt",
    "panel_round",
    "member_verdict",
    "synthesis_result",
    "consult_evidence",
    "consult_partition",
    "evidence_staging",
    "evidence_tool_call",
    "merge_round",
    "request_execution",
    "seeded_plan_envelope",
    "partition_assessment",
    "partition_planning_decision",
    "spec_draft_snapshot",
    "spec_validation",
    "spec_round",
    "spec_decision",
    "spec_ruling_application",
    "spec_evidence_regather",
    "spec_merge_emission",
    "campaign",
    "campaign_approval_decision",
    "campaign_epoch",
    "campaign_fanout_plan",
    "campaign_fanout_send",
    "campaign_role_pin",
    "campaign_role_pin_contract_event",
    "campaign_round",
    "campaign_route_disposition",
    "ask_requests",
    "work_items",
    "work_item_deps",
    "work_item_executions",
    "work_dispatch_intent",
    "work_graph_mint",
    "work_epic_failure",
    "work_settlement_saga",
    "work_owner",
    "manager_task",
    "manager_task_result",
    "module_config",
    "effect_intent",
    "inbox_item",
    "inbox_receipt",
    "persona_source_content",
    "agent",
    "agent_identity_replica_agent",
    "agent_residence",
    "agent_runtime",
    "agent_placement",
    "rooms",
    "room_members",
    "room_events",
    "room_residence_alias",
];

/// The tables the spec lease reads (`CAMPAIGN_MAINTENANCE_DUE_IDS_SQL` and
/// `CAMPAIGN_MAINTENANCE_NEXT_ACTION_SQL`). The pass has no input window, so
/// every commit to one of these tables runs it once; list nothing else. The
/// stall-notice sweep and lease expiry come back from the pass as deadlines, so
/// commits to the tables they read need not wake it.
const CAMPAIGN_MAINTENANCE_INPUTS: &[&str] = &[
    "consult",
    "consult_pause",
    "spec_draft_snapshot",
    "campaign_role_pin",
    "campaign",
];

#[cfg(test)]
mod tests {
    use super::*;
    use PassOwner::*;

    fn fresh() -> AlfonsoCoreStore {
        let dir = crate::ScratchDir::new("background-pass");
        let desc = crate::dev_descriptor(
            "background-pass-tests",
            dir.join("store.db").to_string_lossy(),
        );
        crate::open_migrated_for_tests(&desc)
            .unwrap()
            .with_test_scratch(dir)
    }

    #[test]
    fn campaign_maintenance_reads_start_from_live_rows() {
        let s = fresh();
        s.prepare_deferred_migration_indexes().unwrap();
        let next = s
            .with_conn(|c| {
                // Statistics as recorded in a long-running store, where `campaign`
                // looks smaller than `consult`. With them the planner would drive
                // the lease branch from every stored campaign row.
                c.execute_batch(
                    "ANALYZE; DELETE FROM sqlite_stat1;
                     INSERT INTO sqlite_stat1 VALUES
                       ('campaign','idx_campaign_evidence_reused_from','5 1'),
                       ('campaign','idx_campaign_refired_from','11 1'),
                       ('campaign','idx_campaign_clarify_asks','161 1 1 1'),
                       ('campaign','idx_campaign_phase_lease','161 33 1'),
                       ('campaign','sqlite_autoindex_campaign_1','161 1'),
                       ('consult','consult_caller_project_created_idx','339 16 1'),
                       ('consult','idx_consult_phase_updated','339 57 1'),
                       ('consult','consult_controller_work_idx','339 339'),
                       ('consult','sqlite_autoindex_consult_1','339 1');
                     ANALYZE sqlite_schema;",
                )?;
                let plan = |sql: &str| -> rusqlite::Result<Vec<String>> {
                    let mut statement = c.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
                    let nulls = vec![rusqlite::types::Null; statement.parameter_count()];
                    let steps = statement
                        .query_map(rusqlite::params_from_iter(nulls), |r| r.get::<_, String>(3))?
                        .collect();
                    steps
                };
                plan(CAMPAIGN_MAINTENANCE_NEXT_ACTION_SQL)
            })
            .unwrap();
        assert!(
            next.iter()
                .any(|step| step
                    .starts_with("SEARCH ct USING COVERING INDEX consult_live_fire_state")),
            "{next:?}"
        );
        assert!(
            !next.iter().any(|step| step.starts_with("SCAN cp")),
            "{next:?}"
        );
    }

    #[test]
    fn completed_owner_stays_idle_until_input_or_deadline() {
        let s = fresh();
        let before = s.background_pass_checkpoint(Inbox).unwrap();
        assert!(before.due(100));
        assert!(s
            .background_pass_finished(Inbox, before, Some(200), 100)
            .unwrap());
        let after = s.background_pass_checkpoint(Inbox).unwrap();
        assert!(!after.due(199));
        assert!(after.due(200));
        s.background_pass_changed(Inbox).unwrap();
        assert!(s.background_pass_checkpoint(Inbox).unwrap().due(100));
        assert_eq!(s.background_pass_checkpoint(Flow).unwrap().revision, 0);
    }

    #[test]
    fn change_during_pass_cannot_be_acknowledged() {
        let s = fresh();
        let captured = s.background_pass_checkpoint(Consult).unwrap();
        s.background_pass_changed(Consult).unwrap();
        assert!(!s
            .background_pass_finished(Consult, captured, None, 100)
            .unwrap());
        let after = s.background_pass_checkpoint(Consult).unwrap();
        assert_eq!(after.processed_revision, -1);
        assert!(after.due(0));
    }

    #[test]
    fn raced_input_keeps_the_known_deadline_without_acknowledging_the_revision() {
        let s = fresh();
        let before = s.background_pass_checkpoint(Consult).unwrap();
        s.background_pass_changed(Consult).unwrap();
        assert!(!s
            .background_pass_finished(Consult, before, Some(100), 0)
            .unwrap());
        let after = s.background_pass_checkpoint(Consult).unwrap();
        assert_eq!(after.next_due_ms, Some(100));
        assert_eq!(after.processed_revision, -1);
        assert_ne!(after.revision, before.revision);
    }

    #[test]
    fn overlapping_fanout_safety_pass_cannot_replace_the_owners_checkpoint() {
        let s = fresh();
        let owner = s.background_pass_started(RoomFanout, 100);
        let older = s.background_pass_checkpoint(RoomFanout).unwrap();
        s.background_pass_changed(RoomFanout).unwrap();
        let newer = s.background_pass_checkpoint(RoomFanout).unwrap();
        assert!(newer.input_pending_since_ms.is_some());
        assert!(s
            .background_pass_finished(RoomFanout, newer, Some(250), 150)
            .unwrap());
        assert!(!s
            .background_pass_finished(RoomFanout, older, None, 175)
            .unwrap());
        drop(owner);
        let after = s.background_pass_checkpoint(RoomFanout).unwrap();
        assert_eq!(
            after.lifecycle,
            PassLifecycle::Exited {
                completed_passes: 1
            }
        );
        assert_eq!(after.last_finished_ms, Some(150));
        assert_eq!(after.input_pending_since_ms, None);
        assert!(!after.due(249));
        assert!(after.due(250));
    }

    #[test]
    fn checkpoint_completion_and_private_inputs_write_nothing_and_emit_no_table_event() {
        let s = fresh();
        let feed = s.change_feed().subscribe(None);
        let before = s.with_conn(|c| Ok(c.total_changes())).unwrap();
        let checkpoint = s.background_pass_checkpoint(Inbox).unwrap();
        s.background_pass_finished(Inbox, checkpoint, Some(200), 100)
            .unwrap();
        s.background_pass_changed(Inbox).unwrap();
        assert_eq!(s.with_conn(|c| Ok(c.total_changes())).unwrap(), before);
        assert!(feed.take().is_none());
        assert_eq!(s.with_read(|c| c.query_row("SELECT count(*) FROM sqlite_schema WHERE name='background_pass' OR (type='trigger' AND name GLOB 'background_pass_*')", [], |r| r.get::<_, i64>(0))).unwrap(), 0);
    }

    #[test]
    fn every_inbox_input_commit_invalidates_memory_without_checkpoint_writes() {
        assert_all_input_commits(Inbox);
    }

    #[test]
    fn inbox_wakes_for_worker_run_changes_not_control_frames() {
        use crate::inbox::{CoreNotice, CoreNoticeOutcome, InboxTarget};
        use cortexkit_role_agent_inbox::post::Attention;
        use prefrontal_core::manager::{store::ManagerTaskStore, task_record::RecordTaskInput};
        use serde_json::json;

        let store = fresh();
        let task = "worker";
        store
            .record_task(
                &RecordTaskInput {
                    background_task_id: task.into(),
                    task_state: Some("running".into()),
                    status_snapshot: "running".into(),
                    ..Default::default()
                },
                1,
            )
            .unwrap();
        let target = InboxTarget::Worker(task.into());
        let notice = store
            .inbox_insert_core_notice(
                &target,
                &CoreNotice {
                    family: crate::awaited_work::delivery::AWAITED_WORK_RESULT,
                    idempotency_key: "terminal-result".into(),
                    text: "Result".into(),
                    read_more: "work.show".into(),
                    source: json!({"progress_seq":null}),
                    template: None,
                    slots: Default::default(),
                    replace_key: None,
                    attention: Attention::Wake,
                },
                2,
            )
            .unwrap();
        assert!(
            matches!(notice, CoreNoticeOutcome::Inserted { .. }),
            "{notice:?}"
        );
        store.change_feed().take_inbox_marks();
        let revision = || store.background_pass_checkpoint(Inbox).unwrap().revision;
        let before = revision();
        for frame in 0..200 {
            store
                .set_task_run_overlay(
                    task,
                    json!({
                        "active_run_id":"run", "latest_run_id":"run",
                        "control_step_cursor":frame, "last_control_event_at":3 + frame,
                    }),
                    3 + frame,
                )
                .unwrap();
        }
        assert_eq!(revision(), before + 1);
        store
            .set_task_run_overlay(
                task,
                json!({
                    "latest_run_id":"run",
                    "ended_run":{"runId":"run","state":"completed","sinceMs":203},
                }),
                203,
            )
            .unwrap();
        assert_eq!(revision(), before + 2);
        let marks = store.change_feed().take_inbox_marks();
        assert!(!marks.everybody && marks.targets.is_empty());
    }

    #[test]
    fn every_campaign_maintenance_input_commit_invalidates_memory_without_checkpoint_writes() {
        assert_all_input_commits(CampaignMaintenance);
    }

    #[test]
    fn room_fanout_input_commit_invalidates_memory_without_checkpoint_writes() {
        assert_all_input_commits(RoomFanout);
    }

    #[test]
    fn every_consult_input_commit_invalidates_memory_without_checkpoint_writes() {
        assert_all_input_commits(Consult);
    }

    #[test]
    fn consult_ignores_heartbeat_and_report_retry_telemetry_commits() {
        assert!(!Consult
            .input_tables()
            .contains(&"manager_task_run_heartbeat"));
        assert!(!Consult
            .input_tables()
            .contains(&"manager_task_mason_report_retry"));
        let mut c = rusqlite::Connection::open_in_memory().unwrap();
        c.execute_batch(
            "CREATE TABLE consult(id INTEGER PRIMARY KEY,value INTEGER);
            CREATE TABLE manager_task_run_heartbeat(id INTEGER PRIMARY KEY,value INTEGER);
            CREATE TABLE manager_task_mason_report_retry(id INTEGER PRIMARY KEY,value INTEGER);
            INSERT INTO manager_task_run_heartbeat VALUES(1,0);
            INSERT INTO manager_task_mason_report_retry VALUES(1,0);",
        )
        .unwrap();
        let feed = ChangeFeed::new();
        feed.install(&mut c, &crate::change_journal::feed_observed_tables())
            .unwrap();
        let passes = BackgroundPasses::default();
        passes.watch(&feed);
        for _ in 0..600 {
            c.execute_batch(
                "UPDATE manager_task_run_heartbeat SET value=value+1;
                UPDATE manager_task_mason_report_retry SET value=value+1;",
            )
            .unwrap();
            feed.publish_committed(&c);
        }
        assert_eq!(passes.owner(Consult).checkpoint.lock().unwrap().revision, 0);
        c.execute_batch("INSERT INTO consult VALUES(1,0)").unwrap();
        feed.publish_committed(&c);
        assert_eq!(passes.owner(Consult).checkpoint.lock().unwrap().revision, 1);
    }

    #[test]
    fn campaign_maintenance_ignores_inbox_room_and_agent_commits() {
        // The lease pass reads only these five tables. A commit anywhere else ran
        // one whole pass per commit while it was an input.
        assert_eq!(
            CampaignMaintenance.input_tables(),
            &[
                "consult",
                "consult_pause",
                "spec_draft_snapshot",
                "campaign_role_pin",
                "campaign"
            ]
        );
        let unrelated = ["inbox_item", "room_events", "agent_placement"];
        let mut c = rusqlite::Connection::open_in_memory().unwrap();
        c.execute_batch("CREATE TABLE campaign(id INTEGER PRIMARY KEY,value INTEGER);")
            .unwrap();
        for table in unrelated {
            create_input_table(&c, table);
            c.execute_batch(&format!("INSERT INTO {table}(id,value) VALUES(1,0);"))
                .unwrap();
        }
        let feed = ChangeFeed::new();
        feed.install(&mut c, &crate::change_journal::feed_observed_tables())
            .unwrap();
        let passes = BackgroundPasses::default();
        passes.watch(&feed);
        for _ in 0..600 {
            for table in unrelated {
                c.execute_batch(&format!("UPDATE {table} SET value=value+1"))
                    .unwrap();
                feed.publish_committed(&c);
            }
        }
        let revision = || {
            passes
                .owner(CampaignMaintenance)
                .checkpoint
                .lock()
                .unwrap()
                .revision
        };
        assert_eq!(revision(), 0);
        assert!(
            passes.owner(Inbox).checkpoint.lock().unwrap().revision > 0,
            "the same commits still reach the inbox owner"
        );
        c.execute_batch("INSERT INTO campaign VALUES(1,0)").unwrap();
        feed.publish_committed(&c);
        assert_eq!(revision(), 1);
    }

    #[test]
    fn a_passs_own_writes_wake_other_owners_but_not_itself() {
        let mut c = rusqlite::Connection::open_in_memory().unwrap();
        c.execute_batch("CREATE TABLE campaign(id INTEGER PRIMARY KEY,value INTEGER);")
            .unwrap();
        let feed = ChangeFeed::new();
        feed.install(&mut c, &crate::change_journal::feed_observed_tables())
            .unwrap();
        let passes = BackgroundPasses::default();
        passes.watch(&feed);
        let revision = |owner| passes.owner(owner).checkpoint.lock().unwrap().revision;
        let commit = |c: &rusqlite::Connection, value: i64| {
            c.execute("INSERT OR REPLACE INTO campaign VALUES(1,?1)", [value])
                .unwrap();
            feed.publish_committed(c);
        };
        with_own_pass_writes(CampaignMaintenance, || commit(&c, 1));
        assert_eq!(
            revision(CampaignMaintenance),
            0,
            "the lease pass's own write is no new input for it"
        );
        assert_eq!(revision(Inbox), 1, "other owners still see the commit");
        assert_eq!(revision(Consult), 1);
        // Another owner's scope, and the end of the scope, leave it counted.
        with_own_pass_writes(Inbox, || commit(&c, 2));
        assert_eq!(revision(CampaignMaintenance), 1);
        assert_eq!(revision(Inbox), 1);
        commit(&c, 3);
        assert_eq!(revision(CampaignMaintenance), 2);
        // A commit made by another thread during the scope still counts.
        with_own_pass_writes(CampaignMaintenance, || {
            std::thread::scope(|scope| {
                scope.spawn(|| feed.publish(["campaign".to_owned()].into_iter().collect()));
            });
        });
        assert_eq!(revision(CampaignMaintenance), 3);
    }

    fn create_input_table(c: &rusqlite::Connection, table: &str) {
        let trigger_columns = match table {
            "inbox_item" => {
                ",target_kind TEXT DEFAULT 'head',target_id TEXT DEFAULT 'a',state TEXT DEFAULT 'pending'"
            }
            "room_members" => {
                ",room_id TEXT,agent_id TEXT,inbox_backfill_seq INTEGER,inbox_backfill_through_seq INTEGER"
            }
            "rooms" | "room_events" => ",room_id TEXT",
            "ask_requests" => ",request_id TEXT",
            "module_config" => ",key TEXT",
            _ => "",
        };
        c.execute_batch(&format!(
            "CREATE TABLE \"{table}\"(id INTEGER PRIMARY KEY,value INTEGER{trigger_columns})"
        ))
        .unwrap();
    }

    fn assert_all_input_commits(owner: PassOwner) {
        let mut c = rusqlite::Connection::open_in_memory().unwrap();
        for table in owner.input_tables() {
            create_input_table(&c, table);
        }
        let feed = ChangeFeed::new();
        feed.install(&mut c, &crate::change_journal::feed_observed_tables())
            .unwrap();
        let passes = BackgroundPasses::default();
        passes.watch(&feed);
        let state = passes.owner(owner);
        let mut revision = 0;
        for table in owner.input_tables() {
            for sql in [
                format!("INSERT INTO \"{table}\"(id,value) VALUES(1,1)"),
                format!("UPDATE \"{table}\" SET value=2 WHERE id=1"),
                format!("DELETE FROM \"{table}\" WHERE id=1"),
            ] {
                c.execute_batch(&sql).unwrap();
                feed.publish_committed(&c);
                revision += 1;
                assert_eq!(state.checkpoint.lock().unwrap().revision, revision, "{sql}");
                if owner == Inbox {
                    assert_eq!(feed.inbox_input_revision(), Some(revision as u64), "{sql}");
                }
            }
        }
        // A rolled-back write to an input table publishes nothing.
        let first = owner.input_tables()[0];
        c.execute_batch(&format!(
            "BEGIN; INSERT INTO \"{first}\"(id,value) VALUES(1,1); ROLLBACK;"
        ))
        .unwrap();
        feed.publish_committed(&c);
        assert_eq!(state.checkpoint.lock().unwrap().revision, revision);
        assert_eq!(passes.owner(Flow).checkpoint.lock().unwrap().revision, 0);
        assert_eq!(
            c.query_row(
                "SELECT count(*) FROM sqlite_schema WHERE name='background_pass' OR type='trigger'",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
            0
        );
    }

    #[test]
    fn raw_sql_cascades_and_multirow_commits_invalidate_once_after_commit() {
        let mut c = rusqlite::Connection::open_in_memory().unwrap();
        c.execute_batch(
            "PRAGMA foreign_keys=ON;
             CREATE TABLE inbox_item(id INTEGER PRIMARY KEY,target_kind TEXT,target_id TEXT,state TEXT);
             CREATE TABLE inbox_attempt(id INTEGER PRIMARY KEY,item_id INTEGER REFERENCES inbox_item(id) ON DELETE CASCADE);",
        ).unwrap();
        let feed = ChangeFeed::new();
        feed.install(&mut c, &crate::change_journal::feed_observed_tables())
            .unwrap();
        let passes = BackgroundPasses::default();
        passes.watch(&feed);
        c.execute_batch(
            "BEGIN; INSERT INTO inbox_item VALUES(1,'head','a','pending');
             INSERT INTO inbox_attempt VALUES(1,1),(2,1); COMMIT;",
        )
        .unwrap();
        assert_eq!(passes.owner(Inbox).checkpoint.lock().unwrap().revision, 0);
        feed.publish_committed(&c);
        assert_eq!(passes.owner(Inbox).checkpoint.lock().unwrap().revision, 1);
        let cascade = feed.subscribe(Some(&["inbox_attempt"]));
        c.execute_batch("DELETE FROM inbox_item").unwrap();
        feed.publish_committed(&c);
        assert!(
            cascade.take().is_some(),
            "the child table's cascade must be reported"
        );
        assert_eq!(passes.owner(Inbox).checkpoint.lock().unwrap().revision, 2);
    }
}

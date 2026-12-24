//! The manager domain's async runtime: the full background-task lifecycle.
//!
//! Unlike the sync store domains (work/peer/hire/ask/init), the manager is async and
//! stateful: it ingests session events and dispatches durable effects to the
//! worker runner. It owns launch and prompt delivery,
//! the completion gate + claim/finalize transaction, the reconcile / recovery /
//! stall / circuit-breaker / renudge cadences, and boot rehydration. Key ops:
//!
//!   - `manager.launch`: record the task and drive it from starting to running.
//!   - `manager.status`: report the latest event sequence, counts of unsettled intents,
//!     completing-recovery counts and over-limit slots.
//!
//! Diagnostic ops (`crate::diagnostic_ops`) need a build with the `test-support`
//! feature and `PREFRONTAL_CORE_DIAGNOSTICS=1`. Only the e2e harness uses them.

use crate::consult::service_items::is_consult_owned_clarification_ask;
pub(crate) use crate::gather_evidence::service_items::gather_wire_session;
use crate::gather_evidence::service_items::lineage_usage;
use crate::worktree_runtime::timing as worktree_timing;
use crate::{athena_render, flow_reconcile::FlowReconciler, work_view_render};
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
mod activity_ledger;
#[cfg(test)]
mod peer_preview;
#[cfg(test)]
use peer_preview::{escape_peer_attr, truncate_peer_preview};
mod agent_details_dispatch;
mod agent_retire;
mod attribution_read;
mod board_liveness;
mod campaign_ports;
mod completion_recovery;
mod delivery_backfill;
mod feature_adapters;
mod findings_op;
mod harness_delivery;
#[cfg(test)]
mod harness_projection_tests;
pub(crate) mod head_persona_identity;
mod head_persona_text;
mod health;
mod hire_catalog;
mod host_probes;
#[cfg(test)]
mod hub_invite_notice_tests;
mod identity_dispatch;
mod inbox_adoption;
mod inbox_clocks;
mod inbox_wakes;
mod inbox_worker_prepare;
mod managed_config;
#[cfg(test)]
mod one_way_peer_tests;
mod owned_control;
mod persona_dispatch;
mod phone_transcript;
mod registry_residence;
mod replay_record_retention;
mod reserved_reads;
mod retention_maintenance;
mod room_followup_dispatch;
mod routing_preferences;
mod spool_privacy;
mod startup_cadence;
mod startup_projects;
mod substrate_reconcile;
#[cfg(any(test, feature = "test-support"))]
mod test_construction;
mod wake_owner_hold;
mod worktree_maintenance;
pub(crate) use prefrontal_base::task_lifecycle::quota_wait_notice;
use wake_owner_hold::owner_hold_bound_for;
#[path = "user_notice_push.rs"]
mod user_notice_push;
pub use crate::runner_head_runtime::spawn_watcher;
pub use feature_adapters::schedule_reply_push;
#[doc(hidden)]
pub use user_notice_push::plaintext as notice_push_plaintext;
pub fn spec_spend_breakdown(
    attempts: &[prefrontal_core::consult::types::LlmAttemptRecord],
) -> Vec<prefrontal_core::campaign::spend::SpendGroup> {
    crate::spec::spend::breakdown(attempts)
}
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
#[cfg(test)]
use std::sync::atomic::{AtomicU64, AtomicUsize};
use std::sync::{Arc, Mutex};

use crate::aft_direct::AftDirectError;
use crate::catalog_follower::{read_daemon_catalog_modules, read_daemon_catalog_modules_for};
use crate::clock::now_ms;
use crate::core_context::ManagerObservable;
use crate::heap_future::heap_future;
use crate::llm_runner_consumer::oneshot::{LlmOneshotOutcome, LlmOneshotParams};
#[cfg(test)]
use crate::llm_runner_consumer::provider_message::{
    provider_message_from_error, provider_message_from_error_json, sanitize_provider_message,
    spec_merge_attempt_error,
};
use crate::op_error::ManagerOpError;
use crate::persona_service::PersonaService;
use crate::reconcile_driver::apply_action;
use crate::reconcile_driver::ReconcileStep;
use crate::room_service::RoomService;
#[cfg(test)]
use crate::routing_cooldown::RouteModuleCatalog;

mod flow_dispatch;
use crate::routing_wire::RouteOutcome;
use crate::schedule_driver_contract::RecoveryRearmSite;
use crate::status_line::StatusLineHolder;
use crate::subscription_hub;
use crate::system_reminder::system_reminder;
#[cfg(test)]
use crate::task_lifecycle::broca_provider_retry::*;
#[cfg(test)]
use crate::task_lifecycle::broca_resume::*;
use crate::wake_external_events::produce_room_posts;
use crate::work_run_state::parse_llm_runner_run_state;
use crate::worktree::task_checkout::parse_worktree;
use prefrontal_core::ask::store::AskStore;
#[cfg(test)]
use prefrontal_core::ask::types::AskAnswerKind;
#[cfg(test)]
use prefrontal_core::ask::types::AskPurpose;
use prefrontal_core::ask::types::AskRecipientKind;
use prefrontal_core::ask::types::AskRequest;
#[cfg(test)]
use prefrontal_core::ask::types::AskUrgency;
use prefrontal_core::campaign::store::CampaignStore;
#[cfg(test)]
use prefrontal_core::campaign::types::CampaignPhase;
#[cfg(test)]
use prefrontal_core::campaign::types::MutationOutcome;
#[cfg(test)]
use prefrontal_core::consult::payload_digest;
use prefrontal_core::consult::store::ConsultStore;
use prefrontal_core::consult::types::ConsultKind;
#[cfg(test)]
use prefrontal_core::consult::types::ConsultPhase;
use prefrontal_core::consult::types::ConsultSnapshot;
use prefrontal_core::consult::types::LlmAttemptRecord;
#[cfg(test)]
use prefrontal_core::consult::types::LlmAttemptState;
#[cfg(test)]
use prefrontal_core::consult::types::PrepareLlmAttemptInput;
use prefrontal_core::consult::types::ResolvedRequest;
#[cfg(test)]
use prefrontal_core::consult::types::WriteOnceOutcome;
use prefrontal_core::effects::dispatch::DispatchOutcome;
use prefrontal_core::effects::store::EffectStore;
#[cfg(test)]
use prefrontal_core::effects::store::RecordOutcome;
use prefrontal_core::effects::types::EffectIntent;
use prefrontal_core::effects::types::EffectStatus;
use prefrontal_core::effects::types::IntentOutcome;
#[cfg(test)]
use prefrontal_core::effects::types::RecordIntentInput;
use prefrontal_core::effects::{decide_reconcile, ReconcileBackoff};
#[cfg(test)]
use prefrontal_core::effects::{ReconcileAction, ReconcileProbe};
use prefrontal_core::failure_detail::render_failure_detail;
use prefrontal_core::harness::{
    ArtifactPointerEvent, HarnessRunObservation, ProjectionObservation, PublicEvent,
};
use prefrontal_core::manager::candidacy::apply_event_to_candidacy;
#[cfg(test)]
use prefrontal_core::manager::candidacy::CandidateReason;
use prefrontal_core::manager::candidacy::SessionCandidacy;
use prefrontal_core::manager::canonical::CanonicalEvent;
#[cfg(test)]
use prefrontal_core::manager::canonical::CanonicalPart;
#[cfg(test)]
use prefrontal_core::manager::canonical::MessageOrder;
#[cfg(test)]
use prefrontal_core::manager::completion_gate::compute_signals;
#[cfg(test)]
use prefrontal_core::manager::completion_gate::CompletionDecision;
#[cfg(test)]
use prefrontal_core::manager::rate_limit::capture_rate_limit_signal;
#[cfg(test)]
use prefrontal_core::manager::rate_limit::ProviderWallClass;
#[cfg(test)]
use prefrontal_core::manager::rate_limit::RateLimitKind;
use prefrontal_core::manager::session_status::CanonicalStatus;
use prefrontal_core::manager::session_status::TerminalKind;
#[cfg(test)]
use prefrontal_core::manager::session_status::WaitingOn;
use prefrontal_core::manager::store::FinalizeDisposition;
use prefrontal_core::manager::store::ManagerStoreResult;
use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core::manager::store::PrimarySessionEvidence;
use prefrontal_core::manager::store::TaskCasOutcome;
use prefrontal_core::manager::store::TaskStateUpdate;
use prefrontal_core::manager::store::WorktreeCasOutcome;
use prefrontal_core::manager::store::WorktreePoolAdoptionOutcome;
use prefrontal_core::manager::store::WorktreePoolCasOutcome;
use prefrontal_core::manager::store::WorktreePoolRecord;
use prefrontal_core::manager::store::WorktreePoolState;
use prefrontal_core::manager::store::WorktreeReclaimCandidate;
use prefrontal_core::manager::task_record::FinalizationIntentSpec;
use prefrontal_core::manager::task_record::ManagerTaskRecord;
#[cfg(test)]
use prefrontal_core::manager::task_record::RecordTaskInput;
use prefrontal_core::manager::task_state::TaskTransitionEvent;
use prefrontal_core::manager::{is_substrate_owner, WorkerSubstrate};
#[cfg(test)]
use prefrontal_core::manager::{task_record::SnapshotTaskResultInput, BROCA_SUBSTRATE_OWNER};
use prefrontal_core::peer_messages::types::DEFAULT_HARNESS;
#[cfg(test)]
use prefrontal_core::peer_messages::types::{PeerMessageRecord, PeerMessageUrgency};
use prefrontal_core::rooms::store::RoomStore;
#[cfg(test)]
use prefrontal_core::rooms::types::RoomKind;
use prefrontal_core::rooms::types::{
    framed_room_effect_id, RoomEventKind, RoomEventRecord, RoomIdentity, RoomSnapshot,
};
#[cfg(test)]
use prefrontal_core::rooms::types::{
    CreateRoomInput, JoinPolicy, RoomInviteeInput, RoomMemberRecord, RoomMemberRole, RoomPostInput,
};
use prefrontal_core::wake_plan::WakePlan;
use prefrontal_core::work_graph::store::WorkGraphStore;
use prefrontal_core::work_graph::types::RescoreWorkItemInput;
#[cfg(test)]
use prefrontal_core::work_graph::types::WorkItemType;
#[cfg(test)]
use prefrontal_core_store::agent_registry::AgentRole;
use prefrontal_core_store::agent_registry::AgentRow;
#[cfg(test)]
use prefrontal_core_store::agent_registry::ResidenceHarness;
use prefrontal_core_store::wake_policy::{WakePolicyFilter, WakeScheduleFilter, WakeScopeKind};
#[cfg(test)]
use prefrontal_core_store::work_graph_fixtures::spec_test::SeedSpecCampaign as _;
#[cfg(test)]
use prefrontal_core_store::ProjectIdentitySnapshot;
use prefrontal_core_store::{AlfonsoCoreStore, PersonaRetentionConfig};
#[cfg(test)]
use prefrontal_process::Command;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::time::{Duration, Instant};
#[path = "consent_outcomes.rs"]
pub(crate) mod consent_outcomes;

#[cfg(test)]
use subc_protocol::{Flags, Frame, FrameType, Priority};
#[cfg(test)]
use subc_transport::{read_frame, write_frame};
use tokio::sync::Mutex as AsyncMutex;
#[cfg(test)]
use tokio::sync::Notify;

use crate::callosum_consumer::LazyCallosumPushDeviceConsumer;
use crate::effect_dispatch::EffectDispatchInput;
use crate::effect_dispatch::EffectExecutor;
use crate::harness_attach::{harness_v1_event_body, SessionProjection};
use crate::harness_display::{DisplayChunk, DisplayDeltaIngress};
#[cfg(test)]
use crate::harness_display::{DisplayPartType, DisplayStreamFrame, HarnessV1StreamEvent};
#[cfg(test)]
use crate::llm_runner_consumer::parse_subscription_event;
use crate::llm_runner_consumer::BrocaUsage;
use crate::llm_runner_consumer::LlmRunnerConsumer;
use crate::llm_runner_consumer::LlmRunnerDisplayEvent;
use crate::llm_runner_consumer::LlmRunnerLineageRunState;
#[cfg(test)]
use crate::llm_runner_consumer::LlmRunnerReadPage;
#[cfg(test)]
use crate::llm_runner_consumer::LlmRunnerReadPagePart;
#[cfg(test)]
use crate::llm_runner_consumer::LlmRunnerReadSnapshot;
use crate::llm_runner_consumer::LlmRunnerRunState;
use crate::llm_runner_consumer::LlmRunnerStatusSnapshot;
use crate::module_config::{
    ModuleConfig, SUBSTRATE_SCOPE_ORIGIN_PARAM, SUBSTRATE_SCOPE_PROJECT_PARAM,
};
use crate::projects_consumer::{
    build_projects_consumer, ProjectStampError, ProjectStampOutcome, ProjectsConsumer,
    ProjectsRegistryConfig, SessionLivenessEmitter, SessionLivenessState, SharedProjectsConsumer,
};
use crate::routing_cooldown::CompletionKind;
use crate::routing_cooldown::LazyRoutingCooldownRecorder;
#[cfg(test)]
use crate::routing_cooldown::PanelMember;
use crate::routing_cooldown::RouteCooldownRecorder;
#[cfg(test)]
use crate::routing_cooldown::RouteCooldownUpdate;
use crate::routing_cooldown::RouteModelFact;
use crate::routing_cooldown::RouteSelectInput;
use crate::routing_cooldown::SelectedRoute;
use crate::wake_author;
#[path = "manager_oneshot.rs"]
mod oneshot;
use crate::wake_ops::{self, WakeCaller};

#[path = "repository_session.rs"]
pub(crate) mod repository_session;
use crate::consult::repository_session_error::RepositorySessionPayloadError;
use crate::schedule_driver_contract;

#[cfg(test)]
#[path = "consult_pause.rs"]
mod consult_pause;
mod relay_tools;
#[cfg(test)]
#[path = "schedule_driver_tests.rs"]
mod schedule_driver_tests;
mod settlement_tools;
#[path = "sidekick_detach.rs"]
pub mod sidekick_detach;
#[path = "sidekick_lanes_runtime.rs"]
pub mod sidekick_lanes_runtime;
pub(crate) mod sidekick_task_progress;
#[path = "sidekick_tool.rs"]
pub mod sidekick_tool;
mod worker_status;

#[cfg(test)]
#[path = "subscription_hub/runtime_tests.rs"]
mod subscription_hub_runtime_tests;

#[path = "manager_runtime/work_ports.rs"]
pub(crate) mod work_port_impls;
pub use prefrontal_base::task_lifecycle::work_delivery_items;
pub(crate) use prefrontal_base::task_lifecycle::work_launch_items;
use prefrontal_base::task_lifecycle::work_ports;
pub(crate) use prefrontal_base::task_lifecycle::work_prompt_items;
pub(crate) use prefrontal_base::task_lifecycle::work_recovery_items;
pub(crate) use prefrontal_base::task_lifecycle::work_service;
pub(crate) use prefrontal_base::task_lifecycle::work_session_items;
pub(crate) use prefrontal_base::task_lifecycle::work_settlement_items;
use work_delivery_items::*;
use work_launch_items::*;
pub use work_ports::{OwnedWorkCx, WorkCx};
use work_prompt_items::*;
use work_recovery_items::*;
use work_session_items::*;
use work_settlement_items::*;
#[path = "worker_background_gate.rs"]
mod worker_background_gate;
#[cfg(test)]
pub(crate) use prefrontal_base::test_support::worker_pause;
#[path = "worker_scope_kill.rs"]
mod worker_scope_kill;
pub(crate) use crate::campaign::CampaignService;
use crate::llm_runner_consumer::llm_runner_service::truncate_wire_preview;
#[cfg(test)]
use crate::task_lifecycle::work_params::opt_i64_fence;
use crate::task_lifecycle::work_params::opt_str;
use crate::task_lifecycle::work_params::req_str;
use crate::task_lifecycle::work_params::string_param;
#[cfg(test)]
pub(crate) use crate::task_lifecycle::work_service_completion::BLOCK_TERMINAL_ABORT_INTENT;
#[cfg(test)]
pub(crate) use crate::task_lifecycle::work_service_launch::LAUNCHES_HELD;
pub(crate) use crate::task_lifecycle::work_service_queries::DELIVERY_BACKFILL_BACKSTOP_MS;
#[cfg(test)]
pub(crate) use crate::task_lifecycle::work_service_status_poll::PROVIDER_HOSTLESS_HOLD_MS;
#[cfg(test)]
pub(crate) use crate::task_lifecycle::work_service_status_poll::PROVIDER_UNREADABLE_DEADLINE_MS;
#[cfg(test)]
use crate::worker_liveness::worker_liveness_service_stalls::update_stall_soft_gate;
use crate::worker_liveness::worker_liveness_service_watch::merged_quiet_hours_for_directory;
#[cfg(test)]
pub(crate) use crate::worker_liveness::worker_liveness_service_watch::merged_quiet_hours_from_paths;
use crate::worker_liveness::worker_liveness_service_watch::quiet_hours_contains_now;
use work_service::WorkService;

// The athena.synthesizer persona inventory names the method that sends the synthesis prompt; only the runtime crate can verify that symbol.
const _: () = {
    let _ = CampaignService::consult_runtime_drive_consult_synthesize;
};
// The athena.panel_member persona inventory names the method that builds the member prompt; only the runtime crate can verify that symbol.
const _: () = {
    let _ = CampaignService::prepare_member_attempt;
};
// The sidekick.gather persona inventory names the method that builds the evidence-gathering prompt; only the runtime crate can verify that symbol.
const _: () = {
    let _ = CampaignService::prepare_gather_attempt;
};
crate::wake_external_events::wake_external_events_runtime_items!();
crate::attachments::attachments_runtime_items!();
crate::llm_runner_consumer::llm_runner_consumer_runtime_items!();
crate::worktree_runtime::worktree_runtime_items!();
crate::worker_liveness::worker_liveness_items!();

/// The file in core's data dir whose presence holds new worker launches; see
/// [`ManagerRuntime::launch_hold_since`].
pub(crate) const LAUNCH_HOLD_FILE: &str = "launch-hold";

/// Max `outcome_unknown` intents resolved per reconcile pass (bounds the work per tick).
const RECONCILE_PASS_LIMIT: i64 = 32;
/// How old an open intent must be before the reconcile tick settles it because its task
/// has already finished. The task's own terminal transition settles every eligible open
/// intent that exists when it commits, so this only catches rows recorded afterwards; the
/// delay leaves a prompt recorded while its task is being brought back to life alone. It
/// stays below the 120 s delivery-backlog health floor so such a row clears before health
/// counts it.
const MOOT_TERMINAL_TASK_INTENT_GRACE_MS: i64 = 60_000;
const PRIMARY_SESSION_EVIDENCE_RETENTION_MS: i64 = 7 * 24 * 60 * 60 * 1_000;
const BOARD_STATUS_TTL_MS: u64 = 15 * 60 * 1_000;

/// How long a SETTLED intent (completed/terminal/not_sent/superseded) is retained before the
/// slow-cadence GC prunes it. Long enough that a late redrive still finds the stored result
/// (idempotent dedup), short enough to keep the effect_intent table bounded.
pub(crate) const SETTLED_INTENT_RETENTION_MS: i64 = 60 * 60_000;
/// The health snapshot's settled-throughput window: intents settled in the last 10 minutes.
/// Comfortably inside SETTLED_INTENT_RETENTION_MS, so the rows it counts are never pruned
/// before they are counted.
const HEALTH_SETTLED_WINDOW_MS: i64 = 10 * 60_000;
/// A health snapshot older than this is stale: the recovery cadence refreshes it every
/// SLOW_SWEEP_MS, so a 10-minute age means the counters are no longer trustworthy and the
/// health detail carries a loud STALE-SNAPSHOT marker instead of rendering a timestamp the
/// reader would have to do arithmetic on.
const HEALTH_SNAPSHOT_STALE_MS: i64 = 10 * 60_000;
/// Age floor for the degraded verdict: an unsettled intent only counts toward `critical
/// unsettled` once it is older than this. Normal flight settles in tens of seconds, so a
/// young unsettled intent is routine transit, not a delivery backlog; without the floor the
/// gauge reads permanently degraded under ordinary churn. The floor applies per INTENT, not
/// per class: sent_pending and outcome_unknown are both routine transit while young.
const CRITICAL_UNSETTLED_AGE_FLOOR_MS: i64 = 120_000;
/// How long a Pi plugin's report that a delivery sits in Pi's queue behind a
/// running turn keeps that intent out of the delivery-backlog verdict. The
/// plugin reports on every reconciliation pull and the stamp is rewritten at
/// most every `HOST_QUEUED_REFRESH_MS` (30 s), so a live queue keeps it fresh
/// with room for a reconnect. When the reports stop (the queue was lost with
/// its process or session, or the turn made no progress for the plugin's stall
/// bound), the stamp goes stale and the intent counts as backlog again.
const HOST_QUEUED_FRESH_MS: i64 = 3 * 60_000;
/// A continuously refreshed queue report cannot excuse a delivery forever. Two
/// hours from intent creation allows long research/tool turns (including forty-
/// minute turns) but surfaces multi-hour starvation even if the host stays busy.
/// Never anchor this ceiling to the refreshable queue stamp or reconcile time.
const HOST_QUEUED_MAX_WAIT_MS: i64 = 2 * 60 * 60_000;
pub(crate) const THIRTY_DAYS_MS: i64 = 30 * 24 * 60 * 60_000;
const FOURTEEN_DAYS_MS: i64 = 14 * 24 * 60 * 60_000;
const RETENTION_AGING_INTERVAL_MS: i64 = 10 * 60_000;
pub(crate) const RETENTION_CHUNK: usize = 128;

/// Age past which an accepted-but-unreplied data request is WARN-logged by the recovery
/// cadence ticker (named by method). Half the clients' 10s call budget: the warn fires
/// while the wedged caller is still waiting, so the log names the culprit BEFORE the
/// client-side timeout storm starts.
const REQUEST_UNREPLIED_WARN_MS: i64 = 5_000;
/// Fast candidacy tick cadence (below `FIRST_PROMPT_GRACE_MS`, so an early idle status is
/// looked at again promptly) and the slow status-sweep cadence (the silent-crash backstop, 30s).
const FAST_TICK_MS: u64 = 1_000;
/// Payload fields an undelivered-wake notice takes from the wake it reports: how the wake was
/// addressed (transport, subagent flag, agent and its prompt context, consult scope) so the
/// notice reaches the same session and project. Everything else is left behind. In particular
/// a delivery binding such as `plugin_delivery_generation` (the Pi transcript generation the
/// wake was routed for), `message_id` or `composed_text` describes the wake's own delivery
/// attempt: copied onto the notice after a Pi reload, the generation bound the notice to the
/// retired registration, so it could never be routed to the session's current one.

#[cfg(test)]
const UNDELIVERED_NOTICE_ROUTING_FIELDS: &[&str] = &[
    "transport",
    "target_is_subagent",
    "agent",
    "resolve_prompt_context",
    "scope",
    "model",
    "variant",
    "tools",
    "system",
];

#[cfg(test)]
pub(crate) fn undelivered_notice_payload(
    wake_payload_json: &str,
    target: &str,
    body: &str,
) -> Value {
    let wake = serde_json::from_str::<Value>(wake_payload_json).unwrap_or(Value::Null);
    let mut payload = serde_json::Map::new();
    for field in UNDELIVERED_NOTICE_ROUTING_FIELDS {
        if let Some(value) = wake.get(*field) {
            payload.insert((*field).to_string(), value.clone());
        }
    }
    payload.insert("target_session_id".to_string(), json!(target));
    payload.insert("no_reply".to_string(), json!(false));
    // Preserve the source body across intent retention so warning eligibility
    // can still be rechecked if this fallback waits longer than its source row.
    payload.insert("undelivered_source_payload".to_string(), wake.clone());
    // A genuinely unseen warning is not replaced by a generic instruction to
    // inspect an outcome. Completion fallbacks are fenced by their source key.
    let unseen = wake
        .get("parts")
        .and_then(Value::as_array)
        .map(|parts| {
            parts
                .iter()
                .filter_map(|part| part.get("text").and_then(Value::as_str))
                .collect::<Vec<_>>()
                .join("\n")
        })
        .unwrap_or_default();
    let mut body = body.to_string();
    if !unseen.is_empty() {
        let unseen = unseen
            .replace("<system-reminder>", "")
            .replace("</system-reminder>", "");
        body.push_str(&format!(
            "\nContent whose delivery was not confirmed:\n{}",
            unseen.trim()
        ));
    }
    // Wrap after adding the unseen content so the fallback has one outer notice envelope.
    payload.insert(
        "parts".to_string(),
        json!([{ "type": "text", "text": system_reminder(&body) }]),
    );
    Value::Object(payload)
}
/// Prevent immediately-due product owners from turning their dedicated wake lane into a hot loop.
const RECOVERY_OWNER_WAKE_FLOOR_MS: u64 = 250;

/// Durable no-dark timestamps feed a 30-second sweep with minute-scale thresholds; persisting
/// streaming deltas more often only amplifies writes on the shared SQLite connection.

/// Hold a veto-window proceed while the local user has typed or moved the mouse recently.
const PRESENCE_HOLD_SECONDS: f64 = 90.0;

#[derive(Debug, Clone, Copy)]
struct RecoveryPhaseTiming {
    name: &'static str,
    duration_ms: u64,
    population: u64,
    population_unit: &'static str,
}

#[derive(Debug)]
pub(crate) struct RecoveryIterationTelemetry {
    started_at: Instant,
    phases: Vec<RecoveryPhaseTiming>,
}

impl RecoveryIterationTelemetry {
    pub(crate) fn begin() -> Self {
        Self {
            started_at: Instant::now(),
            phases: Vec::new(),
        }
    }

    fn record(&mut self, name: &'static str, started_at: Instant, population: usize) {
        self.record_millis(
            name,
            started_at.elapsed().as_millis().min(u128::from(u64::MAX)) as u64,
            population,
        );
    }

    fn record_millis(&mut self, name: &'static str, duration_ms: u64, population: usize) {
        self.record_measure(name, duration_ms, population as u64, "rows");
    }

    fn record_bytes(&mut self, name: &'static str, duration_ms: u64, bytes: u64) {
        self.record_measure(name, duration_ms, bytes, "bytes");
    }

    pub(crate) fn record_worktree_steps(&mut self, steps: Vec<worktree_timing::StepTiming>) {
        // Substeps are inclusive diagnostics, not additional recovery phases. Counts
        // are invocations, so repeated root/row checks remain visible even below 1 ms.
        for step in steps {
            self.record_measure(
                step.name,
                step.duration.as_millis().min(u128::from(u64::MAX)) as u64,
                step.calls,
                "calls",
            );
        }
    }

    fn record_measure(
        &mut self,
        name: &'static str,
        duration_ms: u64,
        population: u64,
        population_unit: &'static str,
    ) {
        self.phases.push(RecoveryPhaseTiming {
            name,
            duration_ms,
            population,
            population_unit,
        });
    }

    fn elapsed_ms(&self) -> u64 {
        self.started_at
            .elapsed()
            .as_millis()
            .min(u128::from(u64::MAX)) as u64
    }

    pub(crate) fn summary_line(&self) -> String {
        let phases = self
            .phases
            .iter()
            .map(|phase| {
                format!(
                    "{}={}ms/{}{}",
                    phase.name, phase.duration_ms, phase.population, phase.population_unit
                )
            })
            .collect::<Vec<_>>()
            .join(" ");
        format!("elapsed={}ms {phases}", self.elapsed_ms())
    }
}

/// A product owner still running this long gets a WARN naming it, repeated every further
/// interval of the same length. Owners run on their own tasks, so this is observability only:
/// the recovery loop itself never waits for an owner.
const RECOVERY_OWNER_OVERRUN_WARN_MS: u64 = SLOW_SWEEP_MS;

/// Await `work` and, while it is still pending, log a WARN each time another `bound` elapses.
/// The warning names the work and how long it has been running at the moment the bound is
/// crossed, so a stuck await is visible before (or without) the end-of-pass summary line.
async fn warn_while_overrunning<F: std::future::Future>(
    kind: &'static str,
    name: &'static str,
    bound: std::time::Duration,
    work: F,
) -> F::Output {
    let started = Instant::now();
    let work = prefrontal_core::write_ledger::store_labelled(name, work);
    tokio::pin!(work);
    loop {
        tokio::select! {
            output = &mut work => return output,
            _ = tokio::time::sleep(bound) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: recovery {kind} {name} still running elapsed={}ms bound={}ms",
                    started.elapsed().as_millis(),
                    bound.as_millis()
                );
            }
        }
    }
}

/// Names the recovery-loop phase in progress. A separate watchdog task reads it, so a phase
/// that overruns is reported while it is still running, including a phase that blocks its
/// thread in synchronous store work and so could not report on itself.
#[derive(Debug, Default)]
struct RecoveryPhaseWatch {
    current: Mutex<Option<WatchedRecoveryPhase>>,
}

#[derive(Debug, Clone, Copy)]
struct WatchedRecoveryPhase {
    name: &'static str,
    started: Instant,
    /// How many whole bounds this phase had already been reported for.
    reported_bounds: u32,
}

impl RecoveryPhaseWatch {
    /// Mark `name` as the running phase and return its start instant for telemetry.
    /// Update the loop's task-local store label so slow-access findings name the
    /// phase waiting for or holding a store connection, even after an await.
    fn enter(&self, name: &'static str) -> Instant {
        let started = Instant::now();
        *self.current.lock().expect("recovery phase watch poisoned") = Some(WatchedRecoveryPhase {
            name,
            started,
            reported_bounds: 0,
        });
        prefrontal_core::write_ledger::replace_store_label(format!("{RECOVERY_LOOP_PASS}:{name}"));
        started
    }

    /// The loop is between phases (sleeping or done with the pass). Store calls
    /// outside a phase keep the enclosing recovery-loop label.
    fn idle(&self) {
        *self.current.lock().expect("recovery phase watch poisoned") = None;
        prefrontal_core::write_ledger::replace_store_label(RECOVERY_LOOP_PASS);
    }

    /// The phase in progress, if any. After the loop panics this names the phase it died in.
    fn current_name(&self) -> Option<&'static str> {
        self.current
            .lock()
            .expect("recovery phase watch poisoned")
            .map(|phase| phase.name)
    }

    /// The warning to print when the running phase has crossed another whole `bound` since the
    /// last report, or None when nothing new has overrun.
    fn overrun_report(&self, now: Instant, bound: std::time::Duration) -> Option<String> {
        let mut current = self.current.lock().expect("recovery phase watch poisoned");
        let phase = current.as_mut()?;
        let elapsed = now.saturating_duration_since(phase.started);
        let bound_ms = bound.as_millis().max(1);
        let crossed = u32::try_from(elapsed.as_millis() / bound_ms).unwrap_or(u32::MAX);
        if crossed <= phase.reported_bounds {
            return None;
        }
        phase.reported_bounds = crossed;
        Some(format!(
            "[{PREFRONTAL_MODULE_ID}] WARN: recovery-loop phase {} still running elapsed={}ms bound={}ms",
            phase.name,
            elapsed.as_millis(),
            bound.as_millis()
        ))
    }
}

/// Pass name under which panics in the recovery loop are counted.
const RECOVERY_LOOP_PASS: &str = "recovery_loop";
/// Pass name under which a panicking provider ping task is counted.

/// Recovery-loop state that must outlive a restart after a panic. The single-flight flags are
/// the reason: a fresh flag would let the restarted loop start a second copy of an owner that
/// the panicked loop launched and that is still running.
#[derive(Clone, Default)]
struct RecoveryLoopShared {
    entorhinal_session_sync_in_flight: Arc<AtomicBool>,
    /// When the next Entorhinal session sync may start. Shared so a restarted loop keeps the
    /// once-a-minute spacing instead of syncing again at once.
    entorhinal_session_sync_due: Arc<AtomicI64>,
    project_revalidation_in_flight: Arc<AtomicBool>,
    consent_in_flight: Arc<AtomicBool>,
    project_revalidation: Arc<crate::project_revalidation::ProjectRevalidationLoop>,
    phase_watch: Arc<RecoveryPhaseWatch>,
    worktree_maintenance: Arc<Mutex<worktree_maintenance::WorktreeMaintenance>>,
}

/// Aborts the task when dropped, so cancelling a supervisor also stops the task it awaits.
struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Test-only controls for the recovery cadence. See `ManagerRuntime::recovery_cadence_probe`.
#[cfg(test)]
#[derive(Default)]
struct RecoveryCadenceProbe {
    /// The product owner that must never finish, standing in for an owner stuck on I/O.
    hung_owner: Mutex<Option<DerivedRecoveryDriver>>,
    hung_owner_starts: AtomicUsize,
    reconcile_ticks: AtomicUsize,
    artifact_passes_started: AtomicUsize,
    artifact_pass_finished: tokio::sync::Notify,
    recovery_pass_finished: tokio::sync::Notify,
    /// Replaces the production cadence period so a test observes several passes quickly.
    cadence_ms: AtomicU64,
    /// How many upcoming full recovery passes panic on entering their provider-recovery phase.
    panicking_passes: AtomicUsize,
    /// How many upcoming Broca run-event wake batches panic before taking their wakes.
    panicking_run_event_batches: AtomicUsize,
}

#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct WorktreePoolTickTelemetry {
    discovery_duration_ms: u64,
    pub(crate) discovery_population: usize,
}

#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct WorktreeReclaimTickTelemetry {
    evidence_reclaim_duration_ms: u64,
    pub(crate) evidence_reclaim_rows: usize,
    terminal_cache_purge_duration_ms: u64,
    pub(crate) terminal_cache_purge_bytes: u64,
}

/// The shortest gap between two Entorhinal session-sync passes. Ends need not
/// be immediate, and each pass scans the Broca task rows.
const ENTORHINAL_SESSION_SYNC_INTERVAL_MS: i64 = 60_000;

/// Declared recovery-loop phase names. Production summary_line no longer panics when a
/// spawned owner skips record(); the census unit test is the authority that every name
/// appears on a full pass.
#[allow(dead_code)]
const RECOVERY_LOOP_TELEMETRY_PHASES: &[&str] = &[
    "store_snapshot",
    "cutover",
    "registry",
    "inbox_scheduler",
    "task_recovery",
    "intent_preflight",
    "runner_session_release",
    "entorhinal_session_sync",
    "project_id_revalidation",
    "orphaned_terminal_intent_settlement",
    "effect_reconciliation",
    "terminal_create_orphan_reap",
    "room_deadline_recovery",
    "consult_recovery",
    "spec_recovery",
    "wake_external_events_recovery",
    "attachments_recovery",
    "evidence_reclaim",
    "terminal_cache_purge",
    "worktree_maintenance",
    "worktree_maintenance_background",
    "pool_discovery",
    "deferred_maintenance",
    "delivery_backfill",
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ReconcileOwnerPreparation {
    Ready,
    LostRace,
}

/// Test-only gate that parks each ready reconcile row after it has taken a
/// per-provider permit and entered the per-intent body. Production never
/// enables it. Tests use it as a stand-in for a blocking host call so they can
/// observe overlap (two same-provider rows in the body, a third waiting on the
/// cap, another provider overlapping) and prove the tick does not return until
/// every row is released.
#[cfg(test)]
struct ReconcileTickHold {
    enabled: AtomicBool,
    released: AtomicBool,
    entered: AtomicUsize,
    entered_by_provider: Mutex<HashMap<String, usize>>,
    release: Notify,
}

/// Internal startup only: eligibility and the frozen import key are committed
/// before using the same checked-source transport as an operator import.
pub async fn run_agent_identity_zero_import(
    store: &AlfonsoCoreStore,
    relay: &dyn crate::agent_identity_relay::IdentityRelay,
) -> Result<(), crate::agent_registry_ops::RegistryOpError> {
    #[cfg(any(test, feature = "fault-seams"))]
    if !store.is_agent_identity_cut() {
        return Ok(());
    }
    store
        .cleanup_adopted_agent_identity_zero_import()
        .map_err(|e| crate::agent_registry_ops::RegistryOpError::storage(e.to_string()))?;
    let Some(intent) = store
        .prepare_agent_identity_zero_import(now_ms())
        .map_err(|e| {
            crate::agent_registry_ops::RegistryOpError::new("zero_import_refused", e.to_string())
        })?
    else {
        return Ok(());
    };
    let enrollment = store
        .agent_identity_import_enrollment()
        .map_err(|e| crate::agent_registry_ops::RegistryOpError::storage(e.to_string()))?
        .ok_or_else(|| {
            crate::agent_registry_ops::RegistryOpError::storage("missing zero-import enrollment")
        })?;
    crate::agent_identity_relay::send_zero_import(
        store,
        relay,
        intent,
        enrollment["path"].as_str().unwrap(),
        enrollment["digest"].as_str().unwrap(),
    )
    .await
    .map(|_| ())
    .map_err(|mut e| {
        if e.upstream_code.as_deref() == Some("import_already_done") {
            e.message
                .push_str("; operator must use agent.adopt_cutover with the observed incarnation");
        }
        e
    })
}

/// Compact human age for the health surface: "45s", "4m", "2h". The health reader needs
/// magnitude, not precision: rendering an age instead of a timestamp does the arithmetic
/// the reader will not do.
fn human_duration(ms: i64) -> String {
    let secs = ms.max(0) / 1_000;
    if secs < 60 {
        format!("{secs}s")
    } else if secs < 3_600 {
        format!("{}m", secs / 60)
    } else {
        format!("{}h", secs / 3_600)
    }
}

pub use crate::room_service::room_event_is_actionable_in_mode;

/// How often an operator config error that has not changed is logged again.
const OPERATOR_CONFIG_ERROR_RELOG_MS: i64 = 10 * 60 * 1_000;

/// The line to log about the global operator config on this pass, if any, and
/// the update to `last`, the error last logged and when. A new error is logged
/// at once, even inside the repeat window, so the log never keeps showing an
/// error the file no longer has; an unchanged error is logged again only once
/// the window passes.
fn operator_config_log_line(
    verdict: Option<&str>,
    last: &mut Option<(String, i64)>,
    now: i64,
    path: &std::path::Path,
) -> Option<String> {
    let line = match (verdict, last.as_ref()) {
        (Some(error), None) => format!(
            "[{PREFRONTAL_MODULE_ID}] WARN: {error}; every seat reads this file and asks fall back to block until it parses"
        ),
        (Some(error), Some((logged, _))) if error != logged => {
            format!("[{PREFRONTAL_MODULE_ID}] WARN: {error}; the config error changed")
        }
        (Some(error), Some((_, logged_at)))
            if now - logged_at >= OPERATOR_CONFIG_ERROR_RELOG_MS =>
        {
            format!("[{PREFRONTAL_MODULE_ID}] WARN: {error}; still broken")
        }
        (None, Some(_)) => {
            *last = None;
            return Some(format!(
                "[{PREFRONTAL_MODULE_ID}] INFO: operator config {} parses again",
                path.display()
            ));
        }
        _ => return None,
    };
    *last = verdict.map(|error| (error.to_owned(), now));
    Some(line)
}

// --- Greenfield serialization gate (spec dispatch) ---------------------------
//
// A campaign whose execution directory has no build manifest at the repo root
// is greenfield: every first-wave slice would scaffold the entire workspace,
// so parallel first-wave slices end in layouts that can't be merged. While the workspace is greenfield the dispatcher
// keeps at most one slice in flight and defers the rest until the first slice
// lands the scaffold.

// --- Prose-vs-machine slice plan cross-check (spec synthesize) ---------------
//
// The aggregator narrates its slice plan twice: once as prose in the accreted
// `slice_plan` document section and once as the structured `slice_plan` the
// mint consumes. Without a cross-check, a prose plan of six slices beside a
// one-slice machine plan would mint one slice and look partially minted. The inventory below is deliberately
// conservative: it prefers under-counting the prose so an ambiguous section
// never trips a false divergence.

/// The manager runtime: owns the durable store handle, observable state, and lazily-opened
/// provider channels. Clones share all state through reference-counted handles.
const MODEL_FACT_CACHE_TTL: Duration = Duration::from_secs(60);
const MAX_MODEL_FACT_CACHE_ENTRIES: usize = 256;

/// One routing `model_fact` answer, shared by every reader of a model's facts
/// (attachment vision support and persona model family). Only answers routing
/// actually gave are stored; a failed lookup is never cached.
#[derive(Clone)]
struct CachedModelFact {
    resolved_at: Instant,
    fact: RouteModelFact,
}

/// Workspace placements for agent creation, read from the projects registry
/// once per call. A registry that could not be read is `None`: that is an
/// activation gap, not evidence that a project lacks a workspace, so the
/// authority answers `Unavailable` rather than `Unresolved` for every project.
struct RuntimeWorkspaceAuthority {
    placements: Option<HashMap<String, String>>,
    /// First registered root per project, so a freshly created head has a
    /// durable directory before its first board turn.
    roots: HashMap<String, String>,
}

impl RuntimeWorkspaceAuthority {
    fn from_enumeration(
        enumeration: Result<
            crate::projects_consumer::ProjectsEnumerateResult,
            crate::projects_consumer::UnavailableCause,
        >,
    ) -> Self {
        match enumeration {
            Ok(result) => {
                let mut placements = HashMap::new();
                let mut roots = HashMap::new();
                for project in result.projects {
                    if let Some(root) = project.roots.first() {
                        roots.insert(project.project_id.clone(), root.clone());
                    }
                    if let Some(workspace_id) = project.workspace_id {
                        placements.insert(project.project_id, workspace_id);
                    }
                }
                Self {
                    placements: Some(placements),
                    roots,
                }
            }
            Err(cause) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] agent.create: projects registry enumeration unavailable ({cause:?}); refusing with activation_gap"
                );
                Self {
                    placements: None,
                    roots: HashMap::new(),
                }
            }
        }
    }
}

impl crate::agent_registry_ops::WorkspaceAuthority for RuntimeWorkspaceAuthority {
    fn resolve_project(
        &self,
        project_id: &str,
    ) -> crate::agent_registry_ops::WorkspaceAuthorityOutcome {
        let Some(placements) = self.placements.as_ref() else {
            return crate::agent_registry_ops::WorkspaceAuthorityOutcome::Unavailable;
        };
        placements
            .get(project_id)
            .cloned()
            .map(
                |workspace_id| crate::agent_registry_ops::WorkspaceAuthorityOutcome::Resolved {
                    workspace_id,
                },
            )
            .unwrap_or(crate::agent_registry_ops::WorkspaceAuthorityOutcome::Unresolved)
    }
}

struct RuntimeAuthorityAgreement;

impl crate::agent_registry_ops::AuthorityAgreement for RuntimeAuthorityAgreement {
    fn evaluate(&self) -> crate::agent_registry_ops::AuthorityAgreementState {
        crate::agent_registry_ops::AuthorityAgreementState::ReplicaActive
    }
}

/// Composition-root-owned substrate for domain contexts.
///
/// This private type intentionally carries only a route client, clock, and configuration;
/// the store stays a direct field of the manager. Effects and reconciliation remain fields of the residual manager core;
/// future domains receive narrow traits instead of this container.
#[derive(Clone)]
pub(crate) struct SharedCtx {
    route_client: Arc<dyn RouteCooldownRecorder>,
    pub(crate) clock: Arc<dyn schedule_driver_contract::RecoveryClock>,
    pub(crate) configuration: Arc<Mutex<ModuleConfig>>,
}

impl SharedCtx {
    fn new(
        route_client: Arc<dyn RouteCooldownRecorder>,
        clock: Arc<dyn schedule_driver_contract::RecoveryClock>,
        configuration: Arc<Mutex<ModuleConfig>>,
    ) -> Self {
        Self {
            route_client,
            clock,
            configuration,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct RecoverySleepPlan {
    delay: std::time::Duration,
    owner_only: bool,
}

fn recovery_sleep_plan(
    cadence_sleep: std::time::Duration,
    owner_sleep_ms: u64,
) -> RecoverySleepPlan {
    let owner_sleep =
        std::time::Duration::from_millis(owner_sleep_ms.max(RECOVERY_OWNER_WAKE_FLOOR_MS));
    if owner_sleep < cadence_sleep {
        RecoverySleepPlan {
            delay: owner_sleep,
            owner_only: true,
        }
    } else {
        RecoverySleepPlan {
            delay: cadence_sleep,
            owner_only: false,
        }
    }
}

fn recovery_wake_runs_full_cadence(
    sleep_plan: RecoverySleepPlan,
    cadence_deadline_passed: bool,
) -> bool {
    !sleep_plan.owner_only || cadence_deadline_passed
}

#[derive(Clone, Copy, Debug)]
struct ProductRecoveryDue {
    due_at_ms: i64,
    rearm_generation: u64,
}

#[derive(Debug)]
struct ProductRecoverySchedule {
    owners: [ProductRecoveryDue; 4],
}

impl Default for ProductRecoverySchedule {
    fn default() -> Self {
        Self {
            owners: [ProductRecoveryDue {
                due_at_ms: i64::MIN,
                rearm_generation: 0,
            }; 4],
        }
    }
}

impl ProductRecoverySchedule {
    fn due(&self, owner: DerivedRecoveryDriver) -> ProductRecoveryDue {
        self.owners[owner.index()]
    }

    fn mark_due_now(&mut self, owner: DerivedRecoveryDriver, now: i64) {
        let due = &mut self.owners[owner.index()];
        due.due_at_ms = due.due_at_ms.min(now);
        due.rearm_generation = due.rearm_generation.wrapping_add(1);
    }

    /// An owner invocation started on its own task. Park its due time at `park_until` so the
    /// loop does not keep waking for an owner that is already running; the finished run's
    /// `record_result` replaces this. A rearm that raced the launch keeps its earlier due time.
    fn note_launched(
        &mut self,
        owner: DerivedRecoveryDriver,
        invoked_generation: u64,
        park_until: i64,
    ) {
        let due = &mut self.owners[owner.index()];
        if due.rearm_generation == invoked_generation {
            due.due_at_ms = park_until;
        }
    }

    fn record_result(
        &mut self,
        owner: DerivedRecoveryDriver,
        invoked_generation: u64,
        result: schedule_driver_contract::RecoveryPassResult,
        now: i64,
        backstop_ms: i64,
    ) {
        let due = &mut self.owners[owner.index()];
        if due.rearm_generation != invoked_generation {
            return;
        }
        due.due_at_ms = match result.next_wake() {
            Some(schedule_driver_contract::RecoveryWake::WakeAt(at)) => at,
            None => now.saturating_add(backstop_ms),
        };
    }

    fn next_sleep_ms(&self, now: i64, cadence_ms: i64) -> u64 {
        let earliest = DerivedRecoveryDriver::ALL
            .into_iter()
            .map(|owner| self.due(owner).due_at_ms)
            .min()
            .unwrap_or_else(|| now.saturating_add(cadence_ms));
        u64::try_from(earliest.saturating_sub(now).clamp(0, cadence_ms)).unwrap_or(0)
    }
}

struct CapturedRecoveryClock(i64);

impl schedule_driver_contract::RecoveryClock for CapturedRecoveryClock {
    fn now_ms(&self) -> i64 {
        self.0
    }
}

struct ProductRecoveryDriver {
    owner: DerivedRecoveryDriver,
    runtime: Arc<ManagerRuntime>,
    processed: usize,
}

impl schedule_driver_contract::DomainDriver for ProductRecoveryDriver {
    fn domain_name(&self) -> &'static str {
        self.owner.telemetry_name()
    }

    async fn run_recovery_pass(
        &mut self,
        _budget: schedule_driver_contract::RecoveryBudget,
    ) -> schedule_driver_contract::RecoveryPassResult {
        // These owners run complete passes, so the budget is not applied.
        let owner = self.owner;
        let runtime = Arc::clone(&self.runtime);
        let (result, processed) = warn_while_overrunning(
            "owner",
            owner.telemetry_name(),
            std::time::Duration::from_millis(RECOVERY_OWNER_OVERRUN_WARN_MS),
            async move {
                #[cfg(test)]
                {
                    let probe = &runtime.recovery_cadence_probe;
                    if *probe.hung_owner.lock().expect("cadence probe poisoned") == Some(owner) {
                        probe.hung_owner_starts.fetch_add(1, Ordering::SeqCst);
                        std::future::pending::<()>().await;
                    }
                }
                match owner {
                    DerivedRecoveryDriver::Consult => {
                        runtime
                            .campaign
                            .run_consult_recovery(runtime.owned_campaign_ports())
                            .await
                    }
                    DerivedRecoveryDriver::Spec => {
                        runtime
                            .campaign
                            .run_spec_recovery(runtime.owned_campaign_ports())
                            .await
                    }
                    DerivedRecoveryDriver::WakeExternalEvents => {
                        runtime.run_wake_external_events_recovery().await
                    }
                    DerivedRecoveryDriver::Attachments => runtime.run_attachments_recovery().await,
                }
            },
        )
        .await;
        self.processed = processed;
        result
    }

    fn take_processed(&mut self) -> usize {
        std::mem::take(&mut self.processed)
    }
}

pub(crate) struct BrocaStatusObservation {
    task_id: String,
    started_at: i64,
    observed_at: i64,
    snapshot: LlmRunnerStatusSnapshot,
}

#[derive(Clone)]
pub struct ManagerRuntime {
    pub(crate) core_ctx: Arc<crate::core_context::CoreContext>,
    pub work: Arc<WorkService>,
    pub(crate) campaign: Arc<CampaignService>,
    pub inbox: Arc<crate::inbox_service::InboxService>,
    pub(crate) catalog_policy: inbox_wakes::SharedCatalogPolicy,
    pub rooms: Arc<crate::room_service::RoomService>,
    pub flows: Arc<crate::flow_service::FlowService>,
    pub persona: Arc<crate::persona_service::PersonaService>,
    hydration_enrichment: Option<Arc<dyn crate::worktree_runtime::HydrationEnrichment>>,
    #[cfg(test)]
    pub(crate) test_head_sender: Arc<
        Mutex<Option<Arc<crate::runtime_tests::others::inbox_runner_head_queue::CapturedSender>>>,
    >,
    scope_kills: worker_scope_kill::ScopeKills,
    background_completion: worker_background_gate::BackgroundCompletion,
    /// Reaches the module that collects a session's HTML page for `page.bundle`.
    /// Shared, so a test can install a fake provider on every clone at once.
    page_provider: Arc<Mutex<Arc<dyn crate::page_bundle::PageProviderPort>>>,
    pub(crate) consent: Option<Arc<consent_outcomes::ConsentRuntime>>,
    pub(crate) store: Arc<AlfonsoCoreStore>,
    #[cfg(any(test, feature = "test-support"))]
    work_view_test_clock: Arc<std::sync::atomic::AtomicI64>,
    user_notice_attention_gate: Arc<AsyncMutex<Option<i64>>>,
    pub(crate) say_calls: crate::say::Calls,
    pub(crate) say_reply_tags: Arc<crate::say::ReplyTags>,
    /// The local machine id last ensured against `store`, shared by every
    /// `MachineBindingRegistry` this runtime builds, so residence validation
    /// reuses the ensured local binding on later dispatches while the local
    /// row keeps that id, and ensures again when it changes.
    established_local_machine: crate::machine_binding::EstablishedLocalMachine,
    pub(crate) shared_ctx: SharedCtx,
    identity_relay: Arc<std::sync::RwLock<Arc<dyn crate::agent_identity_relay::IdentityRelay>>>,
    sidekick_artifact_sweep: sidekick_detach::artifact_retention::ArtifactSweep,
    operator_root: Arc<Mutex<PathBuf>>,
    /// Last authoritative host permission catalog. Internal persona producers
    /// read this synchronously and fail closed until a host refresh succeeds.
    pub(crate) live_tool_catalog: Arc<Mutex<Option<crate::persona::ToolCatalog>>>,
    tool_catalog_unavailable_logged: Arc<AtomicBool>,
    agent_details_runner_harnesses: Arc<crate::agent_details::RunnerHarnessCache>,
    pub(crate) runner_head_catalog_cache: Arc<crate::forwarding_provider::CatalogRenderCache>,
    pub remote_providers: Arc<crate::callosum_consumer::remote_providers::RemoteProviders>,
    pub fleet_share: Arc<crate::fleet_share_client::Client>,
    pub(crate) runner_head_history_routes: Arc<crate::runner_head_runtime::HistoryRouteCache>,
    /// One daemon connection per runner-hosted head's scope and runner, shared
    /// by the calls core makes to that runner for the head.
    pub(crate) runner_head_ports: Arc<
        crate::runner_head_runtime::RunnerHeadPortCache<crate::catalog_follower::CatalogConsumer>,
    >,
    #[cfg(test)]
    pub(crate) runner_head_history_factory:
        Option<Arc<dyn crate::runner_head_runtime::HistoryPortFactory>>,
    /// In-memory display projections are pinned until the session lifetime ends.
    harness_sessions: Arc<Mutex<HashMap<String, PinnedHarnessSession>>>,
    /// Latest in-flight step returned by the Broca runner's `run.status`, keyed by task. This
    /// process-local cache is temporary and never written to task storage.
    broca_run_steps:
        Arc<Mutex<HashMap<String, (String, crate::llm_runner_consumer::LlmRunnerStepStatus)>>>,
    /// Last model-content persistence attempt per task. Reserve before entering
    /// storage so concurrent status readers and retries cost at most one write a minute.
    broca_model_content_persisted_at: Arc<Mutex<HashMap<String, i64>>>,
    /// Accepted worker status observations let watchdog guards share an existing poll.
    pub(crate) broca_run_status: Arc<Mutex<HashMap<String, BrocaStatusObservation>>>,
    /// The fleet view `fleet.status` and its watch serve, built on first use.
    fleet_view: std::sync::OnceLock<Arc<crate::fleet_status::FleetView>>,
    /// Woken per session when its display projection is created or removed, so
    /// the phone's display watch can wait for one instead of looking it up on a
    /// timer.
    display_projection_signals: Arc<crate::session_activity::SessionSignals>,
    facts_boot_at: i64,
    /// Agents whose wake delivery is currently held only because the host's
    /// session-status probe keeps failing, keyed by agent id. Health reports an
    /// entry once it has lasted long enough; a later pass that gets past the
    /// probe removes it.
    wake_probe_failures: Arc<Mutex<HashMap<String, crate::wake_external_events::WakeProbeFailure>>>,
    /// Tracks the sidekick calls running in this process, so a
    /// background call can be waited on, cancelled, or stopped with its
    /// caller's turn.
    pub(crate) sidekick_inflight: Arc<crate::sidekick::inflight::SidekickInflight>,
    /// Scripted `host.session_exists` answers keyed by (provider, session), so a
    /// test can state which host owns a session without a live plugin.
    #[cfg(test)]
    pub(crate) scripted_session_ownership: Arc<Mutex<HashMap<(String, String), bool>>>,
    /// Test-only capture of Broca sends re-sent to resume a paused run. When Some, a re-send is
    /// recorded here instead of going to an engine.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) llm_runner_resend_log:
        Arc<Mutex<Option<Vec<crate::llm_runner_consumer::RecordedSend>>>>,
    /// Test-only bound on an OpenCode instance bring-up, in milliseconds; zero
    /// keeps the production bound.
    #[cfg(test)]
    /// Test-only launch reply budget, in milliseconds; zero keeps the production budget.
    /// Tests whose subject is what a launch records, not how fast it replies, raise it so
    /// slow git on a loaded machine cannot turn their launch into a budget refusal.
    #[cfg(test)]
    pub(crate) launch_reply_budget_ms: Arc<AtomicU64>,
    /// Counts fallback ownership reads so tests can prove durable lineage avoids them.
    #[cfg(test)]
    prompt_target_store_read_count: Arc<AtomicUsize>,
    /// Captures cadence deferrals that must remain observable while a store read is retried.
    #[cfg(test)]
    prompt_target_classification_skips: Arc<Mutex<Vec<String>>>,
    /// Parks ready reconcile rows in tests so overlap and join-before-return are observable.
    #[cfg(test)]
    reconcile_tick_hold: Arc<ReconcileTickHold>,
    /// Optional background_task liveness knobs pushed with concurrency config. Defaults preserve a
    /// conservative ten-minute probe and twenty-minute-plus-failed-resume terminal floor.
    worker_liveness_config: Arc<Mutex<WorkerLivenessConfig>>,
    pub(crate) push_sender:
        Arc<crate::push_sender::PushSender<crate::push_sender::SharedPushTransport>>,
    /// Sender keys, phone acknowledgements and Auth-mode sealing for pushes.
    pub(crate) push_auth: Arc<crate::push_auth::PushAuth>,
    pub(crate) confirmation_push_locks: Arc<crate::confirmation_push::ConfirmationPushLocks>,
    pub(crate) confirmation_push_redispatch_in_flight: Arc<AtomicBool>,
    pub(crate) ask_push_delivery_lock: Arc<AsyncMutex<()>>,
    /// Set while a durable push redispatch pass runs, so cadence ticks never
    /// start a second one.
    pub(crate) push_redispatch_in_flight: Arc<AtomicBool>,
    pub(crate) ask_head_scope_reader:
        Arc<std::sync::RwLock<Option<Arc<dyn crate::ask_head::AskHeadScopeReader>>>>,
    /// Heads' `web_search`, relayed to plexus with each head's agent assertion.
    /// The plexus connection web searches travel on.
    web_search_plexus: Arc<dyn crate::web_search_relay::PlexusToolCall>,
    sidekick_web_search: Arc<sidekick_lanes_runtime::ReaderWebSearchRegistry>,
    /// The core-served tools (`changed_text`, and `research` for a lead) of
    /// each live sidekick lead or review session, keyed by its Broca session
    /// id. Core's tool route looks a call up here by the session that made it.
    sidekick_tools: Arc<sidekick_lanes_runtime::SidekickToolRegistry>,
    pub(crate) bus_maintenance: Arc<Mutex<crate::bus::Maintenance>>,
    pub(crate) event_cadence: Arc<crate::bus::event_readers::EventCadence>,
    entorhinal_changes: Arc<crate::bus::entorhinal_changes::Changes>,
    /// Heads' `flow` calls, relayed to basal on routes opened under each
    /// head's session scope.
    /// Terminal-payload retention periods stay separate from consult compaction because they govern different data and cleanup policies.
    pub(crate) aging_retention_config: Arc<Mutex<RetentionAgingConfig>>,
    last_retention_enabled: Arc<AtomicBool>,
    /// The first recovery tick runs payload/blob aging immediately; later ticks wait ten minutes
    /// so these day-scale scans do not run on the 30-second recovery cadence.
    last_aging_retention_at: Arc<AtomicI64>,
    /// Locks for pool-slot git/filesystem operations. A blocking job acquires one before changing
    /// a slot and takes it after the task lock, so cleanup and launch use one consistent order.
    pool_slot_guards: Arc<Mutex<HashSet<i64>>>,
    /// Process-local owners for launches that have claimed a ready slot. The database row remains
    /// the owner across restarts; this set only tells this process which rows still have a live launch.
    pool_acquire_claims: Arc<Mutex<HashSet<i64>>>,
    /// Background creation and hydration use one permit, preventing several expensive cache copies
    /// from running concurrently and competing with launch work.
    pool_fill_lane: Arc<tokio::sync::Semaphore>,
    /// Per-repository orphan-audit cadence and mutation triggers. This is process-local because every
    /// daemon boot intentionally audits once before switching to the ten-minute backstop.
    pub(crate) pool_audit_state: Arc<Mutex<HashMap<String, PoolAuditState>>>,
    /// Repository discovery and launch ranking shared by pool maintenance passes.
    pool_maintenance: Arc<crate::worktree_runtime::pool_ranking::PoolMaintenanceState>,
    /// Bound for a launch that never bound a session. Default five minutes.
    pub(crate) unbound_launch_timeout_ms: Arc<AtomicI64>,
    /// Accepted-but-unreplied request tracking: every data request registers here for its
    /// handler's lifetime; a recovery-cadence ticker WARNs (with the method name) for any
    /// request unreplied past the threshold, and `manager.status` exposes the gauge. Exists
    /// because a wedged handler previously presented ONLY as silent client-side 10s timeouts.
    request_liveness: Arc<crate::request_liveness::RequestLiveness>,
    /// Bounded process-local cache for live model-fact reads. Transcript pagination can
    /// inspect many message rows and every persona dispatch names its model, but each
    /// provider/model pair needs only one short-lived routing lookup; the lock is never
    /// held while the module call is awaited.
    model_fact_cache: Arc<Mutex<HashMap<(String, String), CachedModelFact>>>,
    /// Tracks session busy/idle/gone transitions for the session-liveness KV writer.
    /// Behind a Mutex so boot rehydration can install the emitter with its store.
    pub(crate) session_liveness_emitter: Arc<Mutex<Arc<SessionLivenessEmitter>>>,
    pub(crate) window_canaries: crate::runner_head_runtime::window_check::CanarySlots,
    /// Effective registry config, frozen at boot rather than changed by config writes.
    pub(crate) projects_registry_config: Arc<Mutex<ProjectsRegistryConfig>>,
    startup_projects_registry_config: std::sync::OnceLock<ProjectsRegistryConfig>,
    /// Wake delivery and external-event process state is private to its domain
    /// component. Transitional manager methods reach it only through named ports.
    wake_external_events: crate::wake_external_events::WakeExternalEvents,
    /// Per-product owner deadlines. A clean owner parks until a write re-arms it
    /// or the bounded fail-open backstop expires.
    product_recovery_schedule: Arc<Mutex<ProductRecoverySchedule>>,
    /// Product owners currently running on their own task. An owner still in this set is not
    /// started again, so a slow owner never overlaps itself and never holds the recovery loop.
    product_recovery_in_flight: Arc<Mutex<HashSet<&'static str>>>,
    /// Duration and row count of each product owner run that finished since the recovery loop
    /// last printed its summary line, keyed by owner telemetry name.
    product_recovery_completed: Arc<Mutex<Vec<(&'static str, u64, usize)>>>,
    /// Panic counts of the periodic background passes, by pass name. Every cadence loop records
    /// here instead of dying on a panic, and `domain_health` reports what it holds.
    cadence_panics: Arc<schedule_driver_contract::CadencePanicLedger>,
    /// Becomes true when the recovery loop finishes its first full pass after
    /// start. Reads that start-up does not need, such as the inbox receipt
    /// prune and the catalog use reports, wait for it, so they do not compete
    /// with start-up's own reads for the pooled readers.
    first_recovery_pass: tokio::sync::watch::Sender<bool>,
    /// Test-only controls for the recovery cadence: a product owner forced to never finish, and
    /// counters for the phases a test must see keep running while that owner hangs.
    #[cfg(test)]
    recovery_cadence_probe: Arc<RecoveryCadenceProbe>,
    /// Last run of the worktree inactivity-reclaim pass (ms): the pass walks every unfinalized
    /// worktree row and stats directories, so it runs at most once per WORKTREE_RECLAIM_INTERVAL_MS
    /// rather than on every recovery tick.
    pub(crate) last_worktree_reclaim_at: Arc<AtomicI64>,
    artifact_prune_schedule: Arc<crate::worktree_runtime::janitor::ArtifactPruneSchedule>,
    pub(crate) terminal_cache_state: crate::worktree_runtime::cache_timer::TerminalCacheState,
    /// Set when the next completed-delivery backfill pass must scan the whole window: at
    /// boot, and after a pass that left more work than its batch.
    delivery_backfill_due: Arc<AtomicBool>,
    /// Tasks whose completion re-armed delivery backfill since the last pass. The next
    /// recovery tick re-checks only these tasks; see `manager_runtime/delivery_backfill.rs`.
    delivery_backfill_rearmed: Arc<Mutex<BTreeSet<String>>>,
    /// Last whole-window delivery-backfill launch (ms). Negative means the first tick after
    /// boot has not run yet and must be eager.
    last_delivery_backfill_at: Arc<AtomicI64>,
    /// Single-flight owner for the timeout-heavy delivery-backfill host lane.
    pub(crate) delivery_backfill_in_flight: Arc<AtomicBool>,
    /// Hourly throttle for the gate-off-with-pending-work WARN in `run_ask_silence_pass`.
    last_gate_off_warn_at: Arc<std::sync::atomic::AtomicI64>,
    /// In-memory throttle for the informational log after repeated idle nudges. The nudge
    /// itself is durable; only this low-value log is intentionally process-local.
    /// Task ids whose worktree is currently being operated on (reclaim OR revival hydration).
    /// Serializes the inactivity reclaim against a concurrent `ensure_worktree_ready`: without
    /// this, a revival could re-materialize the directory between the reclaim's staleness check
    /// and its delete, and the running worker would lose its tree.
    pub(crate) worktree_ops_in_flight: Arc<Mutex<HashMap<String, WorktreeOpInfo>>>,
    #[cfg(windows)]
    pool_load_probe: Arc<Mutex<prefrontal_process::WindowsLoadProbe>>,
    /// Per task: when worktree preparation for its first prompt started in this process and
    /// when it finished. In-memory like `worktree_ops_in_flight`; after a restart the
    /// give-up falls back to the task's start time, as it did before this was tracked.
    worktree_preparations: Arc<Mutex<HashMap<String, WorktreePreparation>>>,
    /// Last observed busy-state per parent session with pending asks (renudge sweep only).
    /// Lets the sweep detect a busy→idle transition: the moment a parent finishes the turn it
    /// was in when the question arrived, and renudge then instead of interrupting mid-turn.
    /// In-memory: a restart loses one observation and the time-based debounce still covers it.
    /// Store-derived health counters, precomputed on the recovery cadence. `health.check` reads
    /// THIS instead of the store: the supervisor's probe has a hard 5s deadline and kills the
    /// module on a miss, so a health answer must never queue behind the busy single-writer store
    ///: a CPU-loaded machine turned that exact queueing into supervisor kill + reconnect storm.
    pub(crate) health_store_snapshot: Arc<Mutex<HealthStoreSnapshot>>,
    unshipped_settled_work_in_flight: Arc<AtomicBool>,
    /// Campaign-owned factory state stays private to its domain component.
    credential_resolver: Arc<dyn cortexkit_claustrum_client::CredentialResolver>,
}

impl ManagerRuntime {
    pub async fn yield_forwarded_call(
        &self,
        context: &prefrontal_core_store::relay_record::RelayContext,
        reason: &str,
    ) -> Result<Value, subc_protocol::ErrorBody> {
        let record = self.store.relay_record_for_origin(context).map_err(|_| {
            subc_protocol::ErrorBody::new(
                "store_error",
                "Core couldn't read its record of the relayed call.",
            )
        })?;
        let Some(record) = record.filter(|record| {
            record.context.session == context.session
                && record.context.harness == context.harness
                && record.result.is_none()
                && record.open
        }) else {
            return Ok(json!({"answer":"unknown_call"}));
        };
        if record.provider != "plexus" {
            return Ok(
                json!({"answer":"not_yieldable","reason":"This tool's provider can't hand back a running call, so the call keeps running."}),
            );
        }
        let frame = cortexkit_role_tool_provider::call_yield::YieldArguments::new(
            record.call_key(),
            reason,
        )
        .into_request();
        crate::outbound_scope::core_plexus_call_scoped(
            self.web_search_plexus.as_ref(),
            serde_json::to_vec(&frame).expect("yield serializes"),
            &record.context,
            None,
        )
        .await
        .map_err(crate::web_search_relay::PlexusCallFailure::into_withdrawal_error)
    }

    /// Reuse a status only while its task, session, start time and run id match,
    /// and its age is less than `TERMINAL_BACKSTOP_SILENCE_MS`.
    /// Exact optional-id equality prevents a missing id from matching a known run.
    fn cached_broca_status(
        &self,
        task: &ManagerTaskRecord,
        session_id: &str,
        now: i64,
    ) -> Option<LlmRunnerStatusSnapshot> {
        let state = parse_llm_runner_run_state(task);
        let mut readings = self
            .broca_run_status
            .lock()
            .expect("Broca status cache poisoned");
        let observation = readings.get(session_id)?;
        let run_id = if matches!(
            observation.snapshot.state,
            Some(LlmRunnerLineageRunState::Active | LlmRunnerLineageRunState::Paused)
        ) {
            state.current_run_id()
        } else {
            state.status_run_id()
        };
        if observation.task_id == task.background_task_id
            && task.session_id.as_deref() == Some(session_id)
            && observation.started_at == task.started_at.unwrap_or(task.time_created)
            && observation.snapshot.run_id.as_deref() == run_id
            && now.saturating_sub(observation.observed_at)
                < crate::llm_runner_consumer::TERMINAL_BACKSTOP_SILENCE_MS
        {
            return Some(observation.snapshot.clone());
        }
        readings.remove(session_id);
        None
    }

    pub(crate) fn remember_broca_step(
        &self,
        task_id: &str,
        run_id: Option<&str>,
        state: Option<crate::llm_runner_consumer::LlmRunnerLineageRunState>,
        step: Option<crate::llm_runner_consumer::LlmRunnerStepStatus>,
    ) {
        let mut readings = self
            .broca_run_steps
            .lock()
            .expect("Broca run-step cache poisoned");
        if state == Some(crate::llm_runner_consumer::LlmRunnerLineageRunState::Active) {
            if let (Some(run_id), Some(step)) = (run_id, step) {
                // Status readers run concurrently. A late reply for the same run
                // must not replace a newer step, retry, or content timestamp.
                if readings.get(task_id).is_some_and(|(cached_run, cached)| {
                    cached_run == run_id
                        && (
                            cached.started_at_ms,
                            cached.step_id,
                            cached.attempt_started_at_ms,
                            cached.attempt,
                            cached.last_content_at_ms,
                        ) > (
                            step.started_at_ms,
                            step.step_id,
                            step.attempt_started_at_ms,
                            step.attempt,
                            step.last_content_at_ms,
                        )
                }) {
                    return;
                }
                let last_content = step.last_content_at_ms;
                readings.insert(task_id.to_string(), (run_id.to_string(), step));
                drop(readings);
                if let Some(at) = last_content {
                    let now = now_ms();
                    let mut persisted = self
                        .broca_model_content_persisted_at
                        .lock()
                        .expect("Broca model-content persistence cache poisoned");
                    if persisted
                        .get(task_id)
                        .is_some_and(|previous| now.saturating_sub(*previous) < 60_000)
                    {
                        return;
                    }
                    persisted.insert(task_id.to_string(), now);
                    drop(persisted);
                    if let Err(error) = self.store.record_worker_model_content(task_id, run_id, at)
                    {
                        eprintln!("[{PREFRONTAL_MODULE_ID}] stall watchdog: could not record model activity for {task_id}: {error}");
                    }
                }
                return;
            }
        }
        readings.remove(task_id);
    }

    pub(crate) fn broca_step_for_task(
        &self,
        task_id: &str,
        run_id: Option<&str>,
    ) -> Option<crate::llm_runner_consumer::LlmRunnerStepStatus> {
        let mut readings = self
            .broca_run_steps
            .lock()
            .expect("Broca run-step cache poisoned");
        match readings.get(task_id) {
            Some((cached_run_id, step)) if Some(cached_run_id.as_str()) == run_id => {
                Some(step.clone())
            }
            Some(_) => {
                readings.remove(task_id);
                None
            }
            None => None,
        }
    }
}

impl crate::wake_external_events::WakeExternalEventsCtx for ManagerRuntime {
    fn wake_external_events_now_ms(&self) -> i64 {
        now_ms()
    }
}

impl crate::wake_external_events::WakeExternalEventsRecoverySeam for ManagerRuntime {
    fn recover_wake_schedule_rows(
        &self,
        now: i64,
        budget: schedule_driver_contract::RecoveryBudget,
    ) -> impl std::future::Future<Output = usize> + Send {
        async move { self.wake_external_events_schedule_rows(now, budget) }
    }
}

impl crate::spec::SpecQuerySeam for ManagerRuntime {
    fn spec_status_query(&self, params: Value) -> Result<Value, ManagerOpError> {
        self.campaign
            .spec_status_query_seam(self.campaign_ports(), params)
    }
}

impl crate::consult::ConsultCtx for ManagerRuntime {
    fn consult_retention_days(&self) -> Result<(i64, i64), String> {
        load_consult_retention_days(&self.store)
    }

    fn backfill_terminal_consult_usage(&self) -> Result<(), String> {
        self.store
            .backfill_terminal_consult_usage(RETENTION_CHUNK)
            .map(|_| ())
            .map_err(|error| error.to_string())
    }

    fn prune_raw_consult_attempts(&self, now: i64, raw_attempt_days: i64) -> Result<(), String> {
        self.store
            .prune_raw_consult_attempts(now, raw_attempt_days, RETENTION_CHUNK)
            .map(|_| ())
            .map_err(|error| error.to_string())
    }

    fn prune_synthesis_results(&self, now: i64, child_days: i64) -> Result<(), String> {
        self.store
            .prune_synthesis_results(now, child_days, RETENTION_CHUNK)
            .map(|_| ())
            .map_err(|error| error.to_string())
    }

    fn prune_evidence_staging(&self, now: i64, child_days: i64) -> Result<(), String> {
        self.store
            .prune_evidence_staging(now, child_days, RETENTION_CHUNK)
            .map(|_| ())
            .map_err(|error| error.to_string())
    }

    fn prune_consult_evidence(&self, now: i64, child_days: i64) -> Result<(), String> {
        self.store
            .prune_consult_evidence(now, child_days, RETENTION_CHUNK)
            .map(|_| ())
            .map_err(|error| error.to_string())
    }

    fn prune_member_verdicts(&self, now: i64, child_days: i64) -> Result<(), String> {
        self.store
            .prune_member_verdicts(now, child_days, RETENTION_CHUNK)
            .map(|_| ())
            .map_err(|error| error.to_string())
    }

    fn prune_spec_rounds(&self, now: i64, child_days: i64) -> Result<(), String> {
        self.store
            .prune_spec_rounds(now, child_days, RETENTION_CHUNK)
            .map(|_| ())
            .map_err(|error| error.to_string())
    }
}

#[cfg(any(test, feature = "test-support"))]
impl ManagerRuntime {
    /// Manually driven tests supply the next observation without waiting for
    /// automatic consult retry timing. Preserve failure strikes and drive-cap cooldowns.
    pub fn expire_consult_drive_retry_for_tests(&self, consult_id: &str) {
        self.campaign.consult.clear_drive_retry(consult_id);
    }

    pub fn set_consult_recovery_clock_for_tests(
        &mut self,
        clock: Arc<dyn Fn() -> i64 + Send + Sync>,
    ) {
        struct Clock(Arc<dyn Fn() -> i64 + Send + Sync>);
        impl schedule_driver_contract::RecoveryClock for Clock {
            fn now_ms(&self) -> i64 {
                (self.0)()
            }
        }
        self.shared_ctx.clock = Arc::new(Clock(clock));
    }
}

impl crate::consult::ConsultQuerySeam for ManagerRuntime {
    fn list_consults_query(&self, params: Value) -> Result<Value, ManagerOpError> {
        self.campaign
            .consult_list_query_seam(self.campaign_ports(), params)
    }

    fn get_consult_query(&self, params: Value) -> Result<Value, ManagerOpError> {
        self.campaign
            .consult_get_query_seam(self.campaign_ports(), params)
    }
}

impl subscription_hub::SubscriptionConsumer for ManagerRuntime {
    fn observe_control(
        &self,
        session: &str,
        project_root: Option<&std::path::Path>,
        event: &crate::llm_runner_consumer::LlmRunnerSubscriptionEvent,
    ) {
        if let Some(change) = &event.tool_changed {
            self.work.schedule_worker_tool_refetch(session, change);
        }
        // An open stream passes the root it was opened with; only a caller without one reads it.
        let root = match project_root {
            Some(root) => root.to_path_buf(),
            None => match self.store.task_run_projection_by_session(session) {
                Ok(Some(task)) => task
                    .worktree_path
                    .or(task.parent_directory)
                    .map(PathBuf::from)
                    .unwrap_or_else(|| self.core_ctx.project_root.clone()),
                _ => return,
            },
        };
        self.core_ctx.broca_run_events.views.control(
            &crate::bus::broca_run_events::session_ref_for(&root, session),
            event,
        );
    }

    fn subscription_disconnected(&self, session: &str) {
        match self.store.task_run_projection_by_session(session) {
            Ok(Some(task)) => {
                let root = task
                    .worktree_path
                    .or(task.parent_directory)
                    .map(PathBuf::from)
                    .unwrap_or_else(|| self.core_ctx.project_root.clone());
                let key = crate::bus::broca_run_events::session_ref_for(&root, session);
                if task.task_state.as_deref() == Some("running") {
                    self.core_ctx.broca_run_events.views.disconnect(Some(&key));
                } else {
                    self.core_ctx.broca_run_events.views.retire(Some(&key));
                }
            }
            Ok(None) => self.core_ctx.broca_run_events.views.retire(None),
            Err(_) => self.core_ctx.broca_run_events.views.disconnect(None),
        }
    }

    fn subscription_context(
        &self,
        session_id: &str,
    ) -> subscription_hub::SubscriptionEligibility<subscription_hub::SubscriptionContext> {
        self.work.task_lifecycle_subscription_context(session_id)
    }

    fn subscription_frame_eligibility(
        &self,
        session_id: &str,
    ) -> subscription_hub::SubscriptionEligibility<bool> {
        self.work.task_lifecycle_frame_eligibility(session_id)
    }

    fn consume_display(&self, session_id: &str, display: LlmRunnerDisplayEvent) {
        Arc::new(self.clone()).ingest_llm_runner_display(session_id, display);
    }

    fn flush_display(&self, session_id: &str) {
        self.flush_display_session(session_id);
    }

    fn reconcile_run<'a>(
        &'a self,
        session_id: &'a str,
        event: &'a crate::llm_runner_consumer::LlmRunnerSubscriptionEvent,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = bool> + Send + 'a>> {
        Box::pin(self.work.task_lifecycle_reconcile_broca_run(
            self.work_context().ports,
            session_id,
            event,
        ))
    }

    fn observe_run(
        &self,
        session_id: &str,
        run_id: Option<&str>,
        observation: HarnessRunObservation,
    ) {
        // A run may start and finish between status polls. Its control frame
        // still proves that the worker ran again after an older permission wait.
        if let (Some(run_id), Ok(Some(task))) = (run_id, self.store.get_task_by_session(session_id))
        {
            let state = parse_llm_runner_run_state(&task);
            let older_known_run =
                state.run_sends.contains_key(run_id) && state.status_run_id() != Some(run_id);
            if !older_known_run
                && self
                    .store
                    .release_tool_permission_waits_for_new_run(&task.background_task_id, run_id)
                    .unwrap_or(false)
            {
                self.work.clear_permission_wait_candidacy(&task);
            }
        }
        if !matches!(
            observation,
            HarnessRunObservation::Active | HarnessRunObservation::Paused
        ) {
            self.flush_display_session(session_id);
        }
        self.observe_harness_lineage(session_id, observation);
        if matches!(
            observation,
            HarnessRunObservation::Completed
                | HarnessRunObservation::MaxSteps
                | HarnessRunObservation::Cancelled
                | HarnessRunObservation::Interrupted
                | HarnessRunObservation::Error
        ) {
            if let Some(run_id) = run_id {
                self.work
                    .spawn_broca_run_result_generation(session_id, run_id);
            }
        }
        if !matches!(
            observation,
            HarnessRunObservation::Active | HarnessRunObservation::Paused
        ) {
            self.end_display_session(session_id);
        }
    }

    fn record_usage<'a>(
        &'a self,
        session_id: &'a str,
        run_id: Option<&'a str>,
        usage: BrocaUsage,
    ) -> subscription_hub::SubscriptionFuture<'a> {
        let runtime = Arc::new(self.clone());
        Box::pin(async move {
            runtime
                .record_llm_runner_substrate_usage(session_id, run_id, usage)
                .await;
        })
    }

    fn finished_run(
        &self,
        session: &str,
        run: Option<&str>,
        observation: Option<HarnessRunObservation>,
    ) {
        let (Some(run), Some(observation)) = (run, observation) else {
            return;
        };
        let outcome = match observation {
            HarnessRunObservation::Completed | HarnessRunObservation::MaxSteps => {
                RouteOutcome::Completed
            }
            HarnessRunObservation::Cancelled => RouteOutcome::Cancelled,
            HarnessRunObservation::Interrupted => RouteOutcome::Interrupted,
            HarnessRunObservation::Error => RouteOutcome::Error,
            _ => return,
        };
        let Ok(Some(task)) = self.store.get_task_by_session(session) else {
            return;
        };
        let state = parse_llm_runner_run_state(&task);
        if let Err(error) =
            crate::routing_report::track_run(&self.store, &task.background_task_id, &state, run)
                .and_then(|()| {
                    crate::routing_report::record_end(
                        &self.store,
                        &task,
                        &state,
                        run,
                        outcome,
                        None,
                        now_ms(),
                    )
                    .map(|_| ())
                })
        {
            eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: could not persist terminal report for {run}: {error}");
        }
        let runtime = self.clone();
        tokio::spawn(async move {
            if let Err(error) = crate::routing_report::sweep(
                &runtime.store,
                &runtime.core_ctx.route_cooldown_recorder,
                now_ms(),
            )
            .await
            {
                eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: route.report terminal sweep: {error}");
            }
        });
    }

    fn ingest_canonical<'a>(
        &'a self,
        event: CanonicalEvent,
    ) -> subscription_hub::SubscriptionFuture<'a> {
        let runtime = Arc::new(self.clone());
        Box::pin(async move {
            let _ = runtime
                .ingest_canonical_event(event, HarnessIngressSource::LlmRunner)
                .await;
        })
    }

    fn reattach_display(&self, session_id: &str) {
        self.reattach_display_session(session_id);
    }
}

#[subc_client_rs::async_trait]
impl crate::relay_custody::RelayWithdrawPort for ManagerRuntime {
    async fn withdraw(
        &self,
        record: &prefrontal_core_store::relay_record::RelayRecord,
    ) -> Result<Value, subc_protocol::ErrorBody> {
        if record.context.facts["generic_provider"] == true
            || self
                .core_ctx
                .head_tools
                .owns(&record.provider, &record.tool)
        {
            return self.core_ctx.head_tools.withdraw(record).await;
        }
        if record.provider == "cerebellum" {
            return Ok(json!({"answer":"not_sent", "reason":"retired_at_cutover"}));
        }
        let answer = crate::outbound_scope::core_plexus_call_scoped(
            self.web_search_plexus.as_ref(),
            crate::relay_custody::withdraw_frame(record),
            &record.context,
            None,
        )
        .await
        .map_err(crate::web_search_relay::PlexusCallFailure::into_withdrawal_error)?;
        if let Some(error) = answer.get("error") {
            return Err(serde_json::from_value(error.clone()).unwrap_or_else(|_| {
                subc_protocol::ErrorBody::new("invalid_response", error.to_string())
            }));
        }
        Ok(answer)
    }
}

impl ManagerRuntime {
    /// Composition-root port for the private attachments recovery driver.
    pub async fn run_attachments_recovery(
        self: &Arc<Self>,
    ) -> (schedule_driver_contract::RecoveryPassResult, usize) {
        use schedule_driver_contract::DomainDriver;

        if crate::attachments::ATTACHMENTS_RECOVERY_DRIVER_COUNT == 0 {
            return (schedule_driver_contract::RecoveryPassResult::complete(), 0);
        }
        let budget = schedule_driver_contract::RecoveryBudget::new(
            std::num::NonZeroUsize::new(crate::attachments::ATTACHMENTS_RECOVERY_WORK_ITEM_LIMIT)
                .expect("attachment recovery budget is non-zero"),
        );
        let mut driver = self
            .core_ctx
            .attachments
            .recovery_driver(Arc::clone(&self.store), self.shared_ctx.clock.now_ms());
        let result = driver.run_recovery_pass(budget).await;
        (result, driver.take_processed())
    }

    /// Composition-root port for the private wake/external-events recovery driver.
    pub async fn run_wake_external_events_recovery(
        self: &Arc<Self>,
    ) -> (schedule_driver_contract::RecoveryPassResult, usize) {
        let result = self
            .wake_external_events_runtime_run_wake_external_events_recovery()
            .await;
        self.publish_board_lane_statuses(now_ms());
        result
    }

    /// Publish shared configuration status. Review counts are calculated while
    /// composing each agent's status line, not in a shared project segment.
    fn publish_board_lane_statuses(&self, now: i64) {
        let lane_sessions = self.board_lane_session_index();
        let config_token = Self::global_config_status_token(now);
        let mut roots = lane_sessions.keys().cloned().collect::<BTreeSet<_>>();
        let operator_root = self.operator_root();
        roots.insert(std::fs::canonicalize(&operator_root).unwrap_or(operator_root));
        for root in roots {
            let mut segments = Vec::new();
            if let Some(token) = config_token.as_deref() {
                segments.push(token.to_owned());
            }
            let scope = format!("project:{}", root.to_string_lossy());
            if let Err(error) = self.wake_external_events.publish_board_status_segment(
                scope,
                segments.join(" "),
                BOARD_STATUS_TTL_MS,
                now,
            ) {
                eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: board status publish failed: {error}");
            }
        }
        if let Err(error) = self.wake_external_events.publish_board_status_segment(
            "global".to_string(),
            String::new(),
            BOARD_STATUS_TTL_MS,
            now,
        ) {
            eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: global board status publish failed: {error}");
        }
    }

    fn global_config_status_token(now: i64) -> Option<String> {
        static LAST: Mutex<Option<(String, i64)>> = Mutex::new(None);
        let path = global_prefrontal_config_path();
        let verdict = match std::fs::read_to_string(&path) {
            Ok(doc) => subc_jsonc::jsonc_to_json(&doc)
                .map_err(|error| format!("{}: invalid jsonc: {error}", path.display()))
                .and_then(|json| {
                    serde_json::from_str::<Value>(&json)
                        .map(|_| ())
                        .map_err(
                            |error| match crate::jsonc::serde_position(&error.to_string()) {
                                Some((line, column)) => {
                                    format!("{}:{line}:{column}: {error}", path.display())
                                }
                                None => format!("{}: {error}", path.display()),
                            },
                        )
                })
                .err(),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(error) => Some(format!("unreadable: {error}")),
        };
        let mut last = LAST.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(line) = operator_config_log_line(verdict.as_deref(), &mut last, now, &path) {
            eprintln!("{line}");
        }
        verdict.map(|error| {
            let file = path
                .file_name()
                .map(|name| name.to_string_lossy().into_owned())
                .unwrap_or_else(|| "prefrontal.jsonc".to_string());
            match crate::jsonc::serde_position(&error) {
                Some((line, column)) => format!("CFG! {file}:{line}:{column}"),
                None => format!("CFG! {file}"),
            }
        })
    }

    fn parked_owner_backstop_ms(&self) -> i64 {
        crate::module_config::PARKED_OWNER_BACKSTOP_MS
    }

    fn mark_product_recovery_due(&self, owner: DerivedRecoveryDriver) {
        if owner == DerivedRecoveryDriver::Consult {
            let _ = self.store.background_pass_changed(
                prefrontal_core_store::background_pass::PassOwner::Consult,
            );
            return;
        }
        self.product_recovery_schedule
            .lock()
            .expect("product recovery schedule poisoned")
            .mark_due_now(owner, self.shared_ctx.clock.now_ms());
    }

    pub fn rearm_recovery(&self, site: RecoveryRearmSite) {
        if matches!(
            site,
            RecoveryRearmSite::WakePolicyChange | RecoveryRearmSite::WakeSnoozeChange
        ) {
            self.replan_wakes_now();
        }
        self.mark_product_recovery_due(site.owner());
    }

    /// Start every due product owner on its own task and return how many started, without
    /// waiting for any of them. The recovery loop calls this from both its owner-only wakes and
    /// its full passes; because nothing here awaits an owner, one owner stuck on slow I/O cannot
    /// delay the health snapshot, effect reconciliation, or any other loop phase. An owner that
    /// is still running from an earlier start is skipped (single flight) and started again once
    /// its run finishes and its recorded result says it is due.
    fn launch_due_product_recovery_drivers(self: &Arc<Self>) -> usize {
        let snapshots = {
            let schedule = self
                .product_recovery_schedule
                .lock()
                .expect("product recovery schedule poisoned");
            DerivedRecoveryDriver::ALL.map(|owner| (owner, schedule.due(owner)))
        };
        let now = self.shared_ctx.clock.now_ms();
        let clock = CapturedRecoveryClock(now);
        let mut launched = 0;
        for (owner, due) in snapshots {
            let handles = schedule_driver_contract::spawn_due_single_flight_recovery_drivers(
                &clock,
                &self.product_recovery_in_flight,
                std::iter::once(schedule_driver_contract::ScheduledDomainDriver::new(
                    ProductRecoveryDriver {
                        owner,
                        runtime: Arc::clone(self),
                        processed: 0,
                    },
                    due.due_at_ms,
                    owner.budget(),
                )),
            );
            for handle in handles {
                launched += 1;
                self.product_recovery_schedule
                    .lock()
                    .expect("product recovery schedule poisoned")
                    .note_launched(
                        owner,
                        due.rearm_generation,
                        now.saturating_add(self.parked_owner_backstop_ms()),
                    );
                let runtime = Arc::clone(self);
                let generation = due.rearm_generation;
                tokio::spawn(async move {
                    runtime
                        .finish_product_recovery_run(owner, generation, handle)
                        .await;
                });
            }
        }
        launched
    }

    /// Wait for one owner run on the owner's own completion task, then record its result for
    /// scheduling and its duration for the next recovery-loop summary line.
    async fn finish_product_recovery_run(
        self: &Arc<Self>,
        owner: DerivedRecoveryDriver,
        generation: u64,
        handle: tokio::task::JoinHandle<schedule_driver_contract::RecoveryPassInvocation>,
    ) {
        let started = Instant::now();
        let (result, processed) = match handle.await {
            Ok(invocation) => {
                debug_assert_eq!(invocation.domain_name, owner.telemetry_name());
                (invocation.result, invocation.processed)
            }
            Err(error) => {
                eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: product recovery driver failed: {error}");
                (schedule_driver_contract::RecoveryPassResult::complete(), 0)
            }
        };
        self.product_recovery_schedule
            .lock()
            .expect("product recovery schedule poisoned")
            .record_result(
                owner,
                generation,
                result,
                self.shared_ctx.clock.now_ms(),
                self.parked_owner_backstop_ms(),
            );
        let duration_ms = started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64;
        self.product_recovery_completed
            .lock()
            .expect("product recovery telemetry poisoned")
            .push((owner.telemetry_name(), duration_ms, processed));
    }

    /// Owner runs that finished since the last call, oldest first.
    fn take_completed_product_recovery_runs(&self) -> Vec<(&'static str, u64, usize)> {
        std::mem::take(
            &mut *self
                .product_recovery_completed
                .lock()
                .expect("product recovery telemetry poisoned"),
        )
    }

    fn next_product_recovery_sleep_ms(&self, now: i64) -> u64 {
        self.product_recovery_schedule
            .lock()
            .expect("product recovery schedule poisoned")
            .next_sleep_ms(now, SLOW_SWEEP_MS as i64)
    }
}

/// How long finished data is kept before the aging passes remove it. These
/// used to be the `retention.*` settings; the defaults are now fixed values.
/// Terminal task and attempt metadata is kept; LLM attempt payloads and
/// manager-task prompt blobs are limited. Tests change it to drive the passes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RetentionAgingConfig {
    pub(crate) enabled: bool,
    pub(crate) llm_attempt_payload_days: Option<i64>,
    pub(crate) task_blob_days: Option<i64>,
    pub(crate) wake_fire_days: Option<i64>,
    pub(crate) persona_served_material_days: Option<i64>,
    pub(crate) persona_revision_days: Option<i64>,
}

impl Default for RetentionAgingConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            llm_attempt_payload_days: Some(14),
            task_blob_days: Some(30),
            wake_fire_days: Some(30),
            persona_served_material_days: Some(14),
            persona_revision_days: Some(90),
        }
    }
}

/// A module-wide settings block that core applies from its global config file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CoreConfigBlock {
    Worktrees,
    Attachments,
    Artifacts,
    Workers,
    Module,
    PhonePush,
}

impl CoreConfigBlock {
    const ALL: [Self; 6] = [
        Self::Worktrees,
        Self::Attachments,
        Self::Artifacts,
        Self::Workers,
        Self::Module,
        Self::PhonePush,
    ];
}

/// Project the daemon-managed settings into the internal module config.
pub(crate) fn core_module_config(config: &Value) -> Value {
    let mut module_config = serde_json::Map::new();
    if let Some(remote_exec) = config.get("remote_exec").and_then(Value::as_object) {
        let forwarded: serde_json::Map<String, Value> = ["enabled", "default_demand"]
            .into_iter()
            .filter_map(|key| {
                remote_exec
                    .get(key)
                    .map(|value| (key.to_string(), value.clone()))
            })
            .collect();
        module_config.insert("remote_exec".to_string(), Value::Object(forwarded));
    }
    Value::Object(module_config)
}

fn managed_module_config(view: &subc_protocol::config::ConfigView) -> Value {
    let mut value = core_module_config(&view.effective);
    if value.pointer("/remote_exec/enabled") != Some(&Value::Bool(true))
        || !crate::core_config::review::user_remote_consent(view)
    {
        value["remote_exec"] = json!({"enabled": false});
    }
    value
}

#[cfg(test)]
fn retention_aging_config_from_json(params: &Value) -> Result<RetentionAgingConfig, String> {
    let config = params.get("retention").unwrap_or(params);
    let object = config
        .as_object()
        .ok_or_else(|| "retention must be an object".to_string())?;
    for key in object.keys() {
        if !matches!(
            key.as_str(),
            "enabled"
                | "llm_attempt_payload_days"
                | "task_blob_days"
                | "wake_fire_days"
                | "persona_served_material_days"
                | "persona_revision_days"
        ) {
            return Err(format!("unknown retention key: {key}"));
        }
    }
    let mut parsed = RetentionAgingConfig::default();
    if let Some(enabled) = object.get("enabled") {
        parsed.enabled = enabled
            .as_bool()
            .ok_or_else(|| "retention.enabled must be a boolean".to_string())?;
    }
    for (field, target) in [
        (
            "llm_attempt_payload_days",
            &mut parsed.llm_attempt_payload_days,
        ),
        ("task_blob_days", &mut parsed.task_blob_days),
        ("wake_fire_days", &mut parsed.wake_fire_days),
        (
            "persona_served_material_days",
            &mut parsed.persona_served_material_days,
        ),
        ("persona_revision_days", &mut parsed.persona_revision_days),
    ] {
        let Some(value) = object.get(field) else {
            continue;
        };
        if value.is_null() {
            *target = None;
            continue;
        }
        let days = value
            .as_i64()
            .filter(|days| *days >= 0)
            .ok_or_else(|| format!("retention.{field} must be a non-negative integer or null"))?;
        if days == 0 {
            *target = None;
        } else if days < 3 {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: retention.{field}={days} clamped to 3 days to prevent accidental prompt-history loss"
            );
            *target = Some(3);
        } else {
            *target = Some(days);
        }
    }
    Ok(parsed)
}

/// Fresh queue reports are delivery evidence, not faults. A known idle recipient
/// or a multi-hour wait overrides that evidence; unknown status can rely on the
/// recent report during a reconnect, but only until its freshness window lapses.
fn host_queued_waiting(
    rows: &[prefrontal_core_store::HostQueuedIntent],
    now: i64,
    mut session_idle: impl FnMut(&str) -> Option<bool>,
) -> HashSet<&str> {
    rows.iter()
        .filter(|row| now.saturating_sub(row.queued_at) <= HOST_QUEUED_FRESH_MS)
        .filter(|row| now.saturating_sub(row.created_at) <= HOST_QUEUED_MAX_WAIT_MS)
        .filter(|row| row.target_session.as_deref().and_then(&mut session_idle) != Some(true))
        .map(|row| row.effect_id.as_str())
        .collect()
}

/// The store-derived slice of the health report (everything domain_health would otherwise read
/// from SQLite). `computed_at == 0` means "no pass has run yet" (boot): report Ok with a note
/// rather than blocking boot health on a store read.
#[derive(Debug, Clone, Default)]
pub(crate) struct HealthStoreSnapshot {
    pub(crate) writes_top: String,
    pub(crate) waiting_on_run: i64,
    pub(crate) computed_at: i64,
    // Total counters are retained for compatibility with existing status readers.
    pub(crate) sent_pending: i64,
    pub(crate) outcome_unknown: i64,
    pub(crate) sent_pending_critical: i64,
    pub(crate) outcome_unknown_critical: i64,
    pub(crate) sent_pending_cosmetic: i64,
    pub(crate) outcome_unknown_cosmetic: i64,
    /// The unsettled critical intents behind the counters, with each intent's mint time: the
    /// health surface renders per-intent id + age from these (age is always computed against
    /// `created_at`, never against the snapshot time).
    pub(crate) critical_unsettled: Vec<prefrontal_core::effects::store::UnsettledCriticalIntentRow>,
    /// Wakes held because their owner died and no live host serves their directory. Excluded
    /// from `critical_unsettled`: they are waiting on a host to exist, not a delivery backlog.
    pub(crate) owner_held: Vec<prefrontal_core_store::OwnerHeldIntent>,
    /// Pi deliveries the plugin has reported as held in Pi's own queue behind a
    /// running turn. A fresh report within `HOST_QUEUED_MAX_WAIT_MS` waits for
    /// that turn, not a delivery fault, unless the recipient is now known idle.
    pub(crate) host_queued: Vec<prefrontal_core_store::HostQueuedIntent>,
    /// Intents settled within the last 10 minutes: the throughput sibling that pairs with the
    /// unsettled gauges (a gauge designed to read zero needs a neighbour that does not, else
    /// "0 critical" and "counter never wired" render identically).
    pub(crate) settled_recent: i64,
    pub(crate) completing: usize,
    pub(crate) active_rooms: i64,
    pub(crate) quarantined_rooms_24h: i64,
    pub(crate) quarantined_pool_slots: usize,
    pub(crate) quarantined_pending_guard_pool_slots: usize,
    // The phase-entry timestamp is the durable blocked-since anchor for unsettled teardown.
    pub(crate) memory_store_divergence_total: u64,
    pub(crate) memory_store_divergence_active: u64,
    pub(crate) memory_store_divergence_latest: Option<String>,
    // The task that stayed diverged across consecutive passes, which is what
    // degrades health; `latest` may be a one-pass transient.
    pub(crate) memory_store_divergence_persistent: Option<String>,
    pub(crate) worktree_preservation_failures: Vec<WorktreePreservationFailureRow>,
    // Owner-controlled scratch refusals are notifications, never degraded-health failures.
    pub(crate) worktree_retention_notices: HashMap<String, String>,
    pub(crate) worktree_skipped_untracked_notices: HashMap<String, String>,
    // Terminal preservation failures to tell the owning head about once: the checkout
    // is kept without further retries, so these never degrade health either.
    pub(crate) worktree_exhausted_notices: HashMap<String, String>,
    pub(crate) store_error: Option<String>,
}

struct RuntimeHeadActivityReader(Arc<ManagerRuntime>);

#[async_trait::async_trait]
impl crate::inbox::activity::HeadActivityReader for RuntimeHeadActivityReader {
    async fn read(
        &self,
        residence: &prefrontal_core_store::inbox::InboxResidence,
    ) -> Result<crate::inbox::activity::HeadActivityReading, String> {
        self.read_opencode_status(residence).await
    }
}

impl RuntimeHeadActivityReader {
    async fn read_opencode_status(
        &self,
        residence: &prefrontal_core_store::inbox::InboxResidence,
    ) -> Result<crate::inbox::activity::HeadActivityReading, String> {
        let server = residence
            .address
            .get("server")
            .and_then(Value::as_str)
            .ok_or("OpenCode residence has no server")?;
        let session = residence
            .address
            .get("session")
            .and_then(Value::as_str)
            .ok_or("OpenCode residence has no session")?;
        // OpenCode's status map is directory-scoped. Prefer the session's
        // registered worktree; a provider's launch directory is not evidence
        // of where this head is idle. A native read needs no plugin channel.
        let directory = self
            .0
            .store
            .registry_session_directory("opencode", session)
            .map_err(|error| error.to_string())?
            .or_else(|| self.0.work.session_directory_for_session(session))
            .ok_or("OpenCode session directory is unknown")?;
        crate::inbox::opencode_activity::read_opencode_activity(server, session, &directory).await
    }
}

/// Core utility calls use explore reasoning demand (iq) 30. Routing chooses
/// both model and execution location; the calling head's catalog would describe
/// a different session.
fn core_oneshot_route_input(
    consumer: &str,
    workload: Option<&str>,
    exclude_route_keys: Vec<String>,
) -> RouteSelectInput {
    RouteSelectInput {
        project_root: None,
        tier_consumer: None,
        service_tier: None,
        target_agent: "explore".to_string(),
        consumer: Some(consumer.to_string()),
        executor: None,
        workload: workload.map(str::to_string),
        completion: Some(CompletionKind::FinalText),
        pin: None,
        pin_origin: None,
        pin_fallback: None,
        requirements: json!({ "iq": 30, "eq": 0 }),
        available_models: Vec::new(),
        substrate: None,
        exclude_route_keys,
        required_capabilities: None,
        subscription_keys: Vec::new(),
        prefer_prompt_cache: false,
        task_id: None,
        task_ref: None,
        parent_session_id: None,
        send_id: None,
        concurrency_slots: None,
    }
}

#[cfg(test)]
mod oneshot_consumer_tests;

fn selected_route_model(selected: &SelectedRoute) -> Option<(String, String, Option<String>)> {
    let read_model = |value: &Value| {
        let provider = value
            .get("providerID")
            .or_else(|| value.get("providerId"))
            .or_else(|| value.get("provider"))
            .and_then(Value::as_str)?;
        let model = value
            .get("modelID")
            .or_else(|| value.get("modelId"))
            .or_else(|| value.get("model"))
            .and_then(Value::as_str)?;
        let variant = value
            .get("variant")
            .and_then(Value::as_str)
            .map(str::to_string);
        Some((provider.to_string(), model.to_string(), variant))
    };
    selected
        .prompt_params
        .get("runner")
        .and_then(read_model)
        .or_else(|| read_model(&selected.prompt_params))
        .or_else(|| read_model(&selected.model))
        .or_else(|| {
            let (provider, model) = selected.route_key.split_once('/')?;
            Some((provider.to_string(), model.to_string(), None))
        })
        .map(|(provider, model, variant)| {
            let variant = selected
                .prompt_params
                .get("variant")
                .and_then(Value::as_str)
                .map(str::to_owned)
                .or(variant);
            (provider, model, variant)
        })
}

impl ManagerRuntime {
    crate::wake_external_events::wake_external_events_runtime_methods!();
    crate::attachments::attachments_runtime_methods!();
    crate::llm_runner_consumer::llm_runner_consumer_runtime_methods!();
    crate::worktree_runtime::worktree_runtime_methods!();
    crate::worker_liveness::idle_wait::idle_wait_methods!();
    crate::task_lifecycle::task_lifecycle_methods!();
    cadence::cadence_methods!();
    pub fn set_operator_root(&self, root: PathBuf) {
        let canonical = std::fs::canonicalize(&root).unwrap_or(root);
        *self.operator_root.lock().expect("operator root poisoned") = canonical;
    }

    fn operator_root(&self) -> PathBuf {
        self.operator_root
            .lock()
            .expect("operator root poisoned")
            .clone()
    }

    pub fn new(
        store: Arc<AlfonsoCoreStore>,
        connection_file: PathBuf,
        project_root: PathBuf,
    ) -> Self {
        let sqlite_path = project_root.join(prefrontal_core::module_name!(".db"));
        Self::new_with_sqlite_path(store, connection_file, sqlite_path, project_root)
    }

    fn work_view_now_ms(&self) -> i64 {
        #[cfg(any(test, feature = "test-support"))]
        {
            let fixed = self
                .work_view_test_clock
                .load(std::sync::atomic::Ordering::Relaxed);
            if fixed >= 0 {
                return fixed;
            }
        }
        now_ms()
    }

    /// Build the same graph as one-shot requests, using the manager's view clock.
    pub fn work_graph_read_op(&self, params: Value) -> Result<Value, ManagerOpError> {
        crate::work_graph_read::build_at(&self.store, params, self.work_view_now_ms())
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn set_work_view_clock_for_tests(&self, now: i64) {
        self.work_view_test_clock
            .store(now, std::sync::atomic::Ordering::Relaxed);
    }

    pub fn new_with_sqlite_path(
        store: Arc<AlfonsoCoreStore>,
        connection_file: PathBuf,
        sqlite_path: PathBuf,
        project_root: PathBuf,
    ) -> Self {
        // Core's store is in its own folder in CortexKit's data directory.
        let data_dir = sqlite_path.parent().and_then(Path::parent);
        let route_cooldown_recorder = Arc::new(LazyRoutingCooldownRecorder::new(
            connection_file.clone(),
            project_root.clone(),
            data_dir,
        ));
        Self::new_with_route_cooldown_recorder(
            store,
            connection_file,
            sqlite_path,
            project_root,
            route_cooldown_recorder,
        )
    }

    fn new_with_route_cooldown_recorder(
        store: Arc<AlfonsoCoreStore>,
        connection_file: PathBuf,
        sqlite_path: PathBuf,
        project_root: PathBuf,
        route_cooldown_recorder: Arc<dyn RouteCooldownRecorder>,
    ) -> Self {
        // Construction starts with a disabled consumer until boot rehydration
        // installs the registry mode resolved before HELLO.
        let projects_config = ProjectsRegistryConfig::default();
        let projects_consumer = build_projects_consumer(&projects_config, &project_root);
        let session_liveness_emitter =
            Arc::new(SessionLivenessEmitter::new().with_residence_store(Arc::clone(&store)));
        Self::new_with_consumers(
            store,
            connection_file,
            sqlite_path,
            project_root,
            route_cooldown_recorder,
            SharedProjectsConsumer::new(projects_consumer),
            Arc::new(Mutex::new(session_liveness_emitter)),
            Arc::new(Mutex::new(projects_config)),
        )
    }

    /// Full constructor with injectable consumers (test seam + config-driven wiring).
    fn new_with_consumers(
        store: Arc<AlfonsoCoreStore>,
        connection_file: PathBuf,
        sqlite_path: PathBuf,
        project_root: PathBuf,
        route_cooldown_recorder: Arc<dyn RouteCooldownRecorder>,
        projects_consumer: SharedProjectsConsumer,
        session_liveness_emitter: Arc<Mutex<Arc<SessionLivenessEmitter>>>,
        projects_registry_config: Arc<Mutex<ProjectsRegistryConfig>>,
    ) -> Self {
        route_cooldown_recorder.set_projects_consumer(projects_consumer.clone());
        route_cooldown_recorder.set_report_store(Arc::clone(&store));
        let wake_external_events = crate::wake_external_events::WakeExternalEvents::new();
        let presence = wake_external_events
            .status_line_holder_arc()
            .presence
            .clone();
        if let Err(error) = store.set_presence_router(Arc::new(move |kind, agent| {
            crate::presence::delivery_name(presence.route(kind, agent, now_ms())).to_owned()
        })) {
            tracing::warn!(%error, "Cannot install presence delivery projection");
        }
        let credential_resolver: Arc<dyn cortexkit_claustrum_client::CredentialResolver> = Arc::new(
            cortexkit_claustrum_client::ClaustrumCredentialResolver::new(
                connection_file.clone(),
                prefrontal_core::MODULE_ID,
            ),
        );
        let push_consumer = Arc::new(LazyCallosumPushDeviceConsumer::new(
            connection_file.clone(),
            Arc::clone(&store),
        ));
        // Sender keys are read and used under core's own launch-nonce
        // consumer identity, which holds exact read and seal grants on them.
        let push_auth = Arc::new(crate::push_auth::PushAuth::new(
            Arc::clone(&store),
            Arc::new(crate::push_auth::ResolverSenderKeyVault(Arc::new(
                cortexkit_claustrum_client::ClaustrumCredentialResolver::new(
                    connection_file.clone(),
                    prefrontal_core::MODULE_ID,
                ),
            ))),
        ));
        let push_sender = Arc::new(crate::push_sender::PushSender::with_authority(
            crate::push_sender::SharedPushTransport::new(push_consumer.clone()),
            push_consumer,
            push_auth.clone(),
        ));
        let module_config = Arc::new(Mutex::new(ModuleConfig::default()));
        let shared_ctx = SharedCtx::new(
            Arc::clone(&route_cooldown_recorder),
            Arc::new(schedule_driver_contract::SystemRecoveryClock),
            Arc::clone(&module_config),
        );
        if let Err(error) = store.seed_ask_owner_boot_grace(now_ms()) {
            eprintln!("[ask] owner boot grace seed failed: {error}");
        }

        let web_search_plexus: Arc<dyn crate::web_search_relay::PlexusToolCall> =
            Arc::new(crate::web_search_relay::LazyPlexusToolCall::new(
                connection_file.clone(),
                project_root.clone(),
            ));
        let consent = match consent_outcomes::ConsentRuntime::new(
            Arc::clone(&store),
            Arc::new(crate::consent_client::SubcConsentTransport::new(
                connection_file.clone(),
            )),
        ) {
            Ok(runtime) => Some(Arc::new(runtime)),
            Err(error) => {
                eprintln!("[consent] runtime unavailable: {}", error.message);
                None
            }
        };
        let basal_core = Arc::new(crate::basal_core_client::BasalCoreClient::new(Arc::new(
            crate::flow_relay::subc_route::SubcFlowDialer::new(connection_file.clone()),
        )));
        // Flow discovery also shares this catalog follower with the tracker and
        // reconciler, so both observe the same daemon catalog changes and agree
        // on whether a flow provider is present.
        let head_tools_port = Arc::new(
            crate::head_tools::SubcPort::new(connection_file.clone())
                .with_plugin_grants(crate::plugin_access::granted_tags),
        );
        let flow_presence = prefrontal_base::flow_presence::FlowPresence::new(
            connection_file.clone(),
            head_tools_port.consumer_slot(),
        );
        let flow_templates = crate::flow_templates::TemplateTracker::new(
            Arc::clone(&store),
            Arc::clone(&basal_core),
        )
        .with_presence(Arc::clone(&flow_presence));
        let flow_reconciler = Some(FlowReconciler::follow(&flow_presence, &store, &basal_core));
        // Head tools stop a relayed sidekick call by its relay key when the
        // calling head's turn stops, so both share the registry of running calls.
        let sidekick_inflight = Arc::new(crate::sidekick::inflight::SidekickInflight::default());
        let core_config = Arc::new(crate::core_config::AppliedSettings::new());
        let board_config = Arc::clone(&core_config);
        store.set_board_notice_settings_reader(Arc::new(move || {
            board_config.decision_wait_delay_ms()
        }));
        let core_ctx = Arc::new(crate::core_context::CoreContext {
            store: Arc::clone(&store),
            connection_file: connection_file.clone(),
            catalog_consumer: head_tools_port.consumer_slot(),
            core_config,
            route_cooldown_recorder,
            projects_consumer: projects_consumer.clone(),
            activity: crate::activity_ledger::ActivityLedger::default(),
            attachments: crate::attachments::shared_attachments(),
            sqlite_path,
            project_root: project_root.clone(),
            observable: Arc::new(Mutex::new(ManagerObservable::default())),
            subscription_hub: Arc::new(
                subscription_hub::SubscriptionHub::new(connection_file.clone())
                    .with_catalog_consumer(head_tools_port.consumer_slot())
                    .with_worker_store(Arc::clone(&store))
                    .with_broca_project_ids(crate::llm_runner_consumer::BrocaProjectIds::new(
                        projects_consumer.clone(),
                    )),
            ),
            display_batcher: Arc::default(),
            session_activity_states: Arc::new(Mutex::new(HashMap::new())),
            session_activity: Arc::default(),
            head_tools: Arc::new(
                crate::head_tools::HeadTools::with_port(
                    Arc::clone(&store),
                    head_tools_port.clone(),
                )
                .with_sidekick_inflight(Arc::clone(&sidekick_inflight)),
            ),
            broca_run_events: Arc::default(),
            worktrees: Arc::new(Mutex::new(crate::worktree::WorktreesConfig::default())),
        });
        let inbox = crate::inbox_account_gate::compose(Arc::clone(&core_ctx));
        let rooms = Arc::new(crate::room_service::RoomService::new(Arc::clone(&core_ctx)));
        let flows = Arc::new(crate::flow_service::FlowService::new(
            Arc::clone(&core_ctx),
            flow_reconciler,
            flow_templates,
        ));
        let persona = Arc::new(crate::persona_service::PersonaService::new(
            Arc::clone(&core_ctx),
            Arc::new(crate::campaign::role_pin_map::CampaignPinResume),
        ));
        let work = Arc::new(WorkService::new(core_ctx.clone(), persona.clone()));
        let campaign = Arc::new(CampaignService::new(
            Arc::clone(&core_ctx),
            Arc::clone(&work),
        ));
        let remote_providers = Arc::new(
            crate::callosum_consumer::remote_providers::RemoteProviders::new(
                connection_file.clone(),
            ),
        );
        Self {
            core_ctx,
            work,
            campaign,
            inbox,
            rooms,
            flows,
            persona,
            hydration_enrichment: Some(Arc::new(
                crate::spec::hydration_enrichment::SliceHydrationEnrichment,
            )),
            consent,
            #[cfg(test)]
            test_head_sender: Arc::new(Mutex::new(None)),
            scope_kills: worker_scope_kill::ScopeKills::new(
                connection_file.clone(),
                head_tools_port.consumer_slot(),
            ),
            background_completion: worker_background_gate::BackgroundCompletion::new(
                connection_file.clone(),
                head_tools_port.consumer_slot(),
            ),
            page_provider: Arc::new(Mutex::new(Arc::new(
                crate::page_bundle::SubcPageProviderPort {
                    connection_file: connection_file.clone(),
                    catalog_consumer: head_tools_port.consumer_slot(),
                },
            ))),

            store: Arc::clone(&store),
            #[cfg(any(test, feature = "test-support"))]
            work_view_test_clock: Arc::new(std::sync::atomic::AtomicI64::new(-1)),
            user_notice_attention_gate: Arc::new(AsyncMutex::new(None)),
            say_calls: crate::say::Calls::default(),
            say_reply_tags: Arc::default(),
            established_local_machine: Default::default(),
            shared_ctx,
            identity_relay: Arc::new(std::sync::RwLock::new(Arc::new(
                crate::agent_identity_relay::SubcIdentityRelay {
                    connection_file: connection_file.clone(),
                    project_root: project_root.clone(),
                    catalog_consumer: head_tools_port.consumer_slot(),
                },
            ))),
            sidekick_artifact_sweep: Default::default(),
            operator_root: Arc::new(Mutex::new(project_root.clone())),
            live_tool_catalog: Arc::new(Mutex::new(None)),
            tool_catalog_unavailable_logged: Arc::new(AtomicBool::new(false)),
            agent_details_runner_harnesses: Arc::new(Default::default()),
            runner_head_catalog_cache: Arc::new(Default::default()),
            catalog_policy: None,
            fleet_share: Arc::new(crate::fleet_share_client::Client::new(
                connection_file.clone(),
                remote_providers.clone(),
            )),
            remote_providers,
            runner_head_history_routes: Arc::new(Default::default()),
            runner_head_ports: Arc::new(Default::default()),
            #[cfg(test)]
            runner_head_history_factory: None,
            harness_sessions: Arc::new(Mutex::new(HashMap::new())),
            broca_run_steps: Arc::new(Mutex::new(HashMap::new())),
            broca_model_content_persisted_at: Arc::new(Mutex::new(HashMap::new())),
            broca_run_status: Arc::new(Mutex::new(HashMap::new())),
            fleet_view: std::sync::OnceLock::new(),
            display_projection_signals: Arc::default(),
            facts_boot_at: now_ms(),
            wake_probe_failures: Arc::new(Mutex::new(HashMap::new())),
            sidekick_inflight,
            #[cfg(test)]
            scripted_session_ownership: Arc::new(Mutex::new(HashMap::new())),
            #[cfg(any(test, feature = "test-support"))]
            llm_runner_resend_log: Arc::new(Mutex::new(None)),
            #[cfg(test)]
            #[cfg(test)]
            launch_reply_budget_ms: Arc::new(AtomicU64::new(0)),
            #[cfg(test)]
            prompt_target_store_read_count: Arc::new(AtomicUsize::new(0)),
            #[cfg(test)]
            prompt_target_classification_skips: Arc::new(Mutex::new(Vec::new())),
            #[cfg(test)]
            reconcile_tick_hold: Arc::new(ReconcileTickHold {
                enabled: AtomicBool::new(false),
                released: AtomicBool::new(false),
                entered: AtomicUsize::new(0),
                entered_by_provider: Mutex::new(HashMap::new()),
                release: Notify::new(),
            }),
            pool_slot_guards: Arc::new(Mutex::new(HashSet::new())),
            pool_acquire_claims: Arc::new(Mutex::new(HashSet::new())),
            pool_fill_lane: Arc::new(tokio::sync::Semaphore::new(1)),
            pool_audit_state: Arc::new(Mutex::new(HashMap::new())),
            pool_maintenance: Arc::default(),
            unbound_launch_timeout_ms: Arc::new(AtomicI64::new(
                crate::task_lifecycle::worker_visibility::UNBOUND_LAUNCH_TIMEOUT_MS,
            )),
            worker_liveness_config: Arc::new(Mutex::new(WorkerLivenessConfig::default())),
            push_sender,
            push_auth,
            confirmation_push_locks: Arc::default(),
            confirmation_push_redispatch_in_flight: Arc::default(),
            ask_push_delivery_lock: Arc::new(AsyncMutex::new(())),
            push_redispatch_in_flight: Arc::new(AtomicBool::new(false)),
            ask_head_scope_reader: Arc::new(std::sync::RwLock::new(None)),
            web_search_plexus,
            sidekick_web_search: Arc::new(
                sidekick_lanes_runtime::ReaderWebSearchRegistry::default(),
            ),
            sidekick_tools: Arc::default(),
            bus_maintenance: Arc::default(),
            event_cadence: Arc::default(),
            entorhinal_changes: Arc::default(),
            aging_retention_config: Arc::new(Mutex::new(RetentionAgingConfig::default())),
            last_retention_enabled: Arc::new(AtomicBool::new(true)),
            last_aging_retention_at: Arc::new(AtomicI64::new(-1)),
            request_liveness: crate::request_liveness::RequestLiveness::new(),
            model_fact_cache: Arc::new(Mutex::new(HashMap::new())),
            session_liveness_emitter,
            window_canaries: Default::default(),
            projects_registry_config,
            startup_projects_registry_config: std::sync::OnceLock::new(),
            wake_external_events,
            product_recovery_schedule: Arc::new(Mutex::new(ProductRecoverySchedule::default())),
            product_recovery_in_flight: Arc::new(Mutex::new(HashSet::new())),
            product_recovery_completed: Arc::new(Mutex::new(Vec::new())),
            cadence_panics: Arc::new(schedule_driver_contract::CadencePanicLedger::default()),
            first_recovery_pass: tokio::sync::watch::Sender::new(false),
            #[cfg(test)]
            recovery_cadence_probe: Arc::new(RecoveryCadenceProbe::default()),
            last_worktree_reclaim_at: Arc::new(AtomicI64::new(0)),
            artifact_prune_schedule: Arc::default(),
            terminal_cache_state: Default::default(),
            delivery_backfill_due: Arc::new(AtomicBool::new(true)),
            delivery_backfill_rearmed: Arc::default(),
            last_delivery_backfill_at: Arc::new(AtomicI64::new(-1)),
            delivery_backfill_in_flight: Arc::new(AtomicBool::new(false)),
            last_gate_off_warn_at: Arc::new(std::sync::atomic::AtomicI64::new(0)),
            worktree_ops_in_flight: Arc::new(Mutex::new(HashMap::new())),
            #[cfg(windows)]
            pool_load_probe: Arc::new(Mutex::new(prefrontal_process::WindowsLoadProbe::default())),
            worktree_preparations: Arc::new(Mutex::new(HashMap::new())),
            health_store_snapshot: Arc::new(Mutex::new(HealthStoreSnapshot::default())),
            unshipped_settled_work_in_flight: Arc::new(AtomicBool::new(false)),
            credential_resolver,
        }
    }

    // An alternate store for work-show or a fixture override belongs only to this
    // runtime view. The work state, including its locks, stays shared with the original.
    pub(crate) fn update_core_context(
        &mut self,
        update: impl FnOnce(&mut crate::core_context::CoreContext),
    ) {
        update(Arc::make_mut(&mut self.core_ctx));
        Arc::make_mut(&mut self.work).ctx = Arc::clone(&self.core_ctx);
        let campaign = Arc::make_mut(&mut self.campaign);
        campaign.ctx = Arc::clone(&self.core_ctx);
        campaign.work = Arc::clone(&self.work);
    }

    pub fn credential_resolver(
        &self,
    ) -> std::sync::Arc<dyn cortexkit_claustrum_client::CredentialResolver> {
        Arc::clone(&self.credential_resolver)
    }

    pub fn ensure_local_machine_binding(&self) -> Result<String, ManagerOpError> {
        let local_identity = Self::daemon_boot_identity()?;
        let binding = crate::machine_binding::MachineBindingRegistry::new(
            Arc::clone(&self.store),
            local_identity,
        )
        .with_established_local(Arc::clone(&self.established_local_machine))
        .ensure_local()
        .map_err(|error| ManagerOpError {
            code: error.code,
            message: error.reason,
        })?;
        Ok(binding.machine_id)
    }

    /// Classify the only transport split shared by prompt and parent-wake producers.
    /// Current child rows carry their parent's ownership in `spawn_depth`: depth one means the
    /// parent is a primary session, while deeper rows have a managed parent. Legacy rows without
    /// that lineage must consult the target row, and a failed read remains an error because routing
    /// a managed target through `live_server` can start a second runner for the same session.
    fn classify_prompt_target(
        &self,
        session_id: &str,
        durable_task: Option<&ManagerTaskRecord>,
    ) -> Result<(bool, &'static str), ManagerOpError> {
        let lineage_classification = durable_task.and_then(|task| {
            if task.session_id.as_deref() == Some(session_id) {
                return Some(true);
            }
            (task.parent_session_id.as_deref() == Some(session_id))
                .then_some(task.spawn_depth)
                .flatten()
                .filter(|depth| *depth >= 1)
                .map(|child_depth| child_depth > 1)
        });
        let target_is_subagent = match lineage_classification {
            Some(classification) => classification,
            None => {
                #[cfg(test)]
                self.prompt_target_store_read_count
                    .fetch_add(1, Ordering::Relaxed);
                self.store
                    .get_task_by_session(session_id)
                    .map_err(|error| ManagerOpError::store(error.to_string()))?
                    .is_some()
            }
        };
        Ok((
            target_is_subagent,
            if target_is_subagent {
                "in_process"
            } else {
                "live_server"
            },
        ))
    }

    fn log_prompt_target_classification_skip(
        &self,
        producer: &str,
        session_id: &str,
        error: &ManagerOpError,
    ) {
        let line = format!(
            "[{PREFRONTAL_MODULE_ID}] {producer} skipped for {session_id}: prompt target classification failed: {}",
            error.message
        );
        eprintln!("{line}");
        #[cfg(test)]
        self.prompt_target_classification_skips
            .lock()
            .expect("prompt target classification skip log poisoned")
            .push(line);
    }

    /// Composition seam for an in-process registry or an attested transport.
    /// This is not exposed as a management operation.
    #[doc(hidden)]
    pub fn set_identity_relay(&self, relay: Arc<dyn crate::agent_identity_relay::IdentityRelay>) {
        *self
            .identity_relay
            .write()
            .expect("identity relay poisoned") = relay;
    }

    pub fn assertion_identity_relay(&self) -> Arc<dyn crate::agent_identity_relay::IdentityRelay> {
        Arc::clone(&self.identity_relay.read().expect("identity relay poisoned"))
    }

    pub async fn dispatch_agent_registry(
        self: &Arc<Self>,
        method: &str,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        self.dispatch_agent_registry_as(
            method,
            params,
            crate::agent_registry_ops::RegistryCaller::LocalResidence,
        )
        .await
    }

    pub async fn dispatch_agent_registry_as(
        self: &Arc<Self>,
        method: &str,
        params: Value,
        caller: crate::agent_registry_ops::RegistryCaller,
    ) -> Result<Value, ManagerOpError> {
        use crate::agent_registry_ops::*;
        if is_identity_read(method) {
            let store = Arc::clone(&self.store);
            let method = method.to_owned();
            return tokio::task::spawn_blocking(move || {
                dispatch_identity_read(&method, params, &store)
            })
            .await
            .map_err(|error| {
                ManagerOpError::executor(format!("registry dispatch join failed: {error}"))
            })?
            .map_err(|error| ManagerOpError {
                code: error.code,
                message: error.message,
            });
        }
        if method == OP_FLIP_RESIDENCE {
            if let Some(target) = params["agent_id"].as_str() {
                require_agent_identity_binding_authority(&self.store, &caller, target, None, None)
                    .map_err(|error| ManagerOpError {
                        code: error.code,
                        message: error.message,
                    })?;
            }
        }
        let transition = crate::agent_registry_ops::head_reader_transition_target(method, &params);
        let _reader_guard = if let Some(agent) = transition.as_deref() {
            let guard = crate::runner_head_refresh::head_lock(agent).await;
            self.revoke_head_reader_before_transition_locked(agent)
                .await;
            Some(guard)
        } else {
            None
        };
        let state = self
            .store
            .agent_identity_cutover_state()
            .map_err(ManagerOpError::store)?;
        if state.is_some() && crate::agent_identity_relay::handles(method) {
            return self
                .dispatch_agent_identity_relay_at_root(method, params, None, &caller)
                .await
                .map_err(|e| ManagerOpError {
                    code: e.code,
                    message: e.message,
                });
        }
        let reply = self
            .dispatch_agent_registry_unpaired(method, params.clone(), caller)
            .await?;
        if state.is_some() && method == OP_MATERIALIZE {
            // The side effect runs once. Re-read the resulting digest and its
            // applied pair as a compatibility read, never replay the local op.
            let projected = Box::pin(
                self.dispatch_agent_registry(OP_RESOLVE, json!({"agent_id":params["agent_id"]})),
            )
            .await?;
            if projected.get("agent").is_none() {
                return Err(ManagerOpError {
                    code: "gone",
                    message: "agent terminalized before the local digest projection".into(),
                });
            }
            return Ok(projected);
        }
        Ok(reply)
    }

    async fn dispatch_agent_registry_unpaired(
        self: &Arc<Self>,
        method: &str,
        params: Value,
        caller: crate::agent_registry_ops::RegistryCaller,
    ) -> Result<Value, ManagerOpError> {
        let authority = if method == crate::agent_registry_ops::OP_CREATE {
            Some(RuntimeWorkspaceAuthority::from_enumeration(
                self.core_ctx.projects_consumer.load().enumerate().await,
            ))
        } else {
            None
        };
        let changed_agent = (method == crate::agent_registry_ops::OP_FLIP_RESIDENCE)
            .then(|| params["agent_id"].as_str().map(str::to_owned))
            .flatten();
        let runtime = Arc::clone(self);
        let owned_method = method.to_owned();
        let result = tokio::task::spawn_blocking(move || {
            runtime.dispatch_agent_registry_unpaired_blocking(
                &owned_method,
                params,
                authority,
                &caller,
            )
        })
        .await
        .map_err(|error| {
            ManagerOpError::executor(format!("registry dispatch join failed: {error}"))
        })?;
        if result
            .as_ref()
            .is_ok_and(|reply| reply["phase"] == "completed")
        {
            if let Some(agent_id) = changed_agent {
                self.launch_head_registration(Some(agent_id));
            }
        }
        result
    }

    fn launch_head_registration(self: &Arc<Self>, agent_id: Option<String>) {
        let runtime = Arc::clone(self);
        tokio::spawn(async move {
            let advertised = crate::entorhinal_sessions::LifecycleGate::shared()
                .advertised(
                    runtime.connection_file(),
                    &runtime.core_ctx.catalog_consumer,
                )
                .await;
            crate::entorhinal_session_sync::sync_head_bindings(
                &runtime.store,
                &runtime.session_service(),
                advertised,
                now_ms(),
                agent_id.as_deref(),
            )
            .await;
        });
    }

    fn dispatch_agent_registry_unpaired_blocking(
        self: &Arc<Self>,
        method: &str,
        params: Value,
        authority: Option<RuntimeWorkspaceAuthority>,
        caller: &crate::agent_registry_ops::RegistryCaller,
    ) -> Result<Value, ManagerOpError> {
        if let Some(authority) = authority {
            let created = crate::agent_registry_ops::dispatch_with_authorities(
                method,
                params,
                self.store.as_ref(),
                &authority,
                &RuntimeAuthorityAgreement,
            )
            .map_err(|error| ManagerOpError {
                code: error.code,
                message: error.message,
            })?;
            // A head's durable project directory is read from its session's
            // candidate row (persona catalog roots, wake delivery). That row was
            // only ever minted by a board turn, so a freshly created head could
            // not be flushed or served until it had posted once. Seed it from the
            // registry's root at creation; later activity keeps it current.
            let project_id = created.pointer("/agent/project_id").and_then(Value::as_str);
            let session = created
                .pointer("/agent/residence/address_json/session")
                .and_then(Value::as_str);
            if let (Some(project_id), Some(session)) = (project_id, session) {
                if let Some(root) = authority.roots.get(project_id) {
                    self.work
                        .note_primary_session_evidence(session, root, now_ms());
                }
            }
            if let Some(agent_id) = created.pointer("/agent/agent_id").and_then(Value::as_str) {
                // Creation is already committed. The scope owner rebuilds missing
                // scopes from the registry, so a retryable scope write must not
                // make the caller believe that creating the agent failed.
                if let Err(error) = self.store.register_head_session_scope(agent_id, now_ms()) {
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] created agent {agent_id}; head scope registration deferred to owner sync: {error}"
                    );
                }
                crate::scope_owner::scope_set_changed();
            }
            return Ok(created);
        }
        if !matches!(
            method,
            crate::agent_registry_ops::OP_DELIVER
                | crate::agent_registry_ops::OP_WAKE
                | crate::agent_registry_ops::OP_MATERIALIZE
                | crate::agent_registry_ops::OP_FLIP_RESIDENCE
        ) {
            return crate::agent_registry_ops::dispatch_with_reconciler(
                method,
                params,
                self.store.as_ref(),
                &crate::agent_registry_ops::DisabledWorkspaceAuthority,
                &RuntimeAuthorityAgreement,
                caller,
                self.flows.require_flow_reconciler()?,
            )
            .map_err(|error| ManagerOpError {
                code: error.code,
                message: error.message,
            });
        }
        let agreement = RuntimeAuthorityAgreement;
        let environment = self.registry_environment()?;
        crate::agent_registry_ops::dispatch_with_residence(
            method,
            params,
            self.store.as_ref(),
            &crate::agent_registry_ops::DisabledWorkspaceAuthority,
            &agreement,
            &environment,
            caller,
        )
        .map_err(|error| ManagerOpError {
            code: error.code,
            message: error.message,
        })
    }

    pub async fn run_agent_registry_recovery(self: &Arc<Self>) -> usize {
        if !self
            .store
            .agent_registry_activation_marker_exists()
            .unwrap_or(false)
        {
            return 0;
        }
        let relay = Arc::clone(&self.identity_relay.read().expect("identity relay poisoned"));
        let creates =
            crate::agent_identity_relay::recover_local_creates(&self.store, relay.as_ref())
                .await
                .unwrap_or(0);
        let recovered = tokio::task::block_in_place(|| {
            crate::agent_registry_ops::recover_residence_work(&self.store, || {
                self.registry_environment().ok().map(Box::new)
            })
            .unwrap_or(0)
                + creates
        });
        if recovered > 0 {
            self.launch_head_registration(None);
        }
        recovered
    }

    pub fn activate_agent_identity_replica(&self) -> Result<(), String> {
        self.store
            .activate_agent_identity_replica(now_ms())
            .map_err(|e| e.to_string())?;
        crate::scope_owner::scope_set_changed();
        Ok(())
    }

    pub(crate) async fn stamp_provider_identity(
        &self,
        origin_dir: &str,
    ) -> Result<ProjectStampOutcome, ManagerOpError> {
        self.core_ctx
            .projects_consumer
            .stamp_project_id(Path::new(origin_dir))
            .await
            .map_err(|error| match error {
                ProjectStampError::InvalidOrigin => ManagerOpError {
                    code: "project_origin_invalid",
                    message: "provider registration origin is invalid".to_string(),
                },
                ProjectStampError::OriginUnclassifiable => ManagerOpError {
                    code: "project_origin_classification_failed",
                    message: "provider registration origin could not be classified".to_string(),
                },
                ProjectStampError::CanonicalQueryFailure => ManagerOpError {
                    code: "project_origin_query_failed",
                    message: "provider registration origin query failed; retry later".to_string(),
                },
            })
    }

    pub(crate) fn prepare_reconcile_intent_owner(
        &self,
        intent: &mut EffectIntent,
        now: i64,
    ) -> ReconcileOwnerPreparation {
        if is_substrate_owner(&intent.owner_provider).is_some()
            && prefrontal_core::effects::is_wake_effect_type(&intent.effect_type)
        {
            if let Some(target) = intent.target_session.as_deref() {
                let parent_owner = match self.undelivered_notice_owner(intent, target, now) {
                    Ok(owner) => owner,
                    Err(_) => return ReconcileOwnerPreparation::LostRace,
                };
                if parent_owner != intent.owner_provider {
                    match self.store.rehome_intent_owner(
                        &intent.effect_id,
                        &intent.owner_provider,
                        &parent_owner,
                        now,
                    ) {
                        Ok(true) => {
                            intent.owner_provider = parent_owner;
                            intent.intent_epoch = 0;
                        }
                        Ok(false) | Err(_) => return ReconcileOwnerPreparation::LostRace,
                    }
                }
            }
        }
        if prefrontal_core::effects::is_wake_effect_type(&intent.effect_type) {
            let _ = self.store.clear_owner_hold(&intent.effect_id);
        }
        ReconcileOwnerPreparation::Ready
    }

    /// Refresh the store-derived health counters (recovery cadence). Failures are captured INTO
    /// the snapshot (surfacing as Degraded on the next probe) instead of failing the pass.
    #[cfg(test)]
    pub(crate) fn refresh_health_store_snapshot(&self, now: i64) {
        let tasks = self.store.list_non_terminal_tasks().ok();
        self.refresh_health_store_snapshot_from(now, tasks.as_deref());
    }

    fn refresh_health_store_snapshot_from(&self, now: i64, tasks: Option<&[ManagerTaskRecord]>) {
        let divergence = self.work.working_set.divergence_snapshot();
        let mut snap = HealthStoreSnapshot {
            writes_top: self.store.writes_top_snapshot(),
            computed_at: now,
            memory_store_divergence_total: divergence.total,
            memory_store_divergence_active: divergence.active,
            memory_store_divergence_latest: divergence.latest,
            memory_store_divergence_persistent: divergence.persistent,
            ..Default::default()
        };
        match self.store.count_unsettled_intents() {
            Ok(u) => {
                snap.sent_pending = u.sent_pending;
                snap.outcome_unknown = u.outcome_unknown;
                snap.sent_pending_critical = u.sent_pending_critical;
                snap.outcome_unknown_critical = u.outcome_unknown_critical;
                snap.waiting_on_run = u.waiting_on_run;
                snap.sent_pending_cosmetic = u.sent_pending_cosmetic;
                snap.outcome_unknown_cosmetic = u.outcome_unknown_cosmetic;
            }
            Err(e) => snap.store_error = Some(e.to_string()),
        }
        if snap.store_error.is_none() {
            match self.store.list_unsettled_critical_intents() {
                Ok(rows) => snap.critical_unsettled = rows,
                Err(e) => snap.store_error = Some(e.to_string()),
            }
        }
        if snap.store_error.is_none() {
            match self.store.list_owner_held_intents() {
                Ok(rows) => snap.owner_held = rows,
                Err(e) => snap.store_error = Some(e.to_string()),
            }
        }
        if snap.store_error.is_none() {
            match self.store.list_host_queued_intents() {
                Ok(rows) => snap.host_queued = rows,
                Err(e) => snap.store_error = Some(e.to_string()),
            }
        }
        if snap.store_error.is_none() {
            // Settled-throughput sibling: intents settled in the last 10 minutes. Settled rows
            // prune after SETTLED_INTENT_RETENTION_MS, which comfortably exceeds this window.
            match self
                .store
                .count_recently_settled_intents(now - HEALTH_SETTLED_WINDOW_MS)
            {
                Ok(count) => snap.settled_recent = count,
                Err(e) => snap.store_error = Some(e.to_string()),
            }
        }
        if snap.store_error.is_none() {
            match tasks {
                Some(tasks) => {
                    snap.completing = tasks
                        .iter()
                        .filter(|t| t.task_state.as_deref() == Some("completing"))
                        .count();
                }
                None => snap.store_error = Some("non-terminal task snapshot unavailable".into()),
            }
        }
        if snap.store_error.is_none() {
            match self.store.room_health_counts(now) {
                Ok(counts) => {
                    snap.active_rooms = counts.active_rooms;
                    snap.quarantined_rooms_24h = counts.quarantined_rooms_24h;
                }
                Err(e) => snap.store_error = Some(e.to_string()),
            }
        }
        if snap.store_error.is_none() {
            match self.store.list_worktree_pool_slots(None) {
                Ok(slots) => {
                    snap.quarantined_pool_slots = slots
                        .iter()
                        .filter(|slot| slot.state == WorktreePoolState::Quarantined)
                        .count();
                    snap.quarantined_pending_guard_pool_slots = slots
                        .iter()
                        .filter(|slot| slot.state == WorktreePoolState::QuarantinedPendingGuard)
                        .count();
                }
                Err(e) => snap.store_error = Some(e.to_string()),
            }
        }
        let mut current = self
            .health_store_snapshot
            .lock()
            .expect("health snapshot poisoned");
        snap.worktree_preservation_failures = current.worktree_preservation_failures.clone();
        snap.worktree_retention_notices = std::mem::take(&mut current.worktree_retention_notices);
        snap.worktree_skipped_untracked_notices =
            std::mem::take(&mut current.worktree_skipped_untracked_notices);
        snap.worktree_exhausted_notices = std::mem::take(&mut current.worktree_exhausted_notices);
        *current = snap;
    }

    pub fn request_liveness(&self) -> &Arc<crate::request_liveness::RequestLiveness> {
        &self.request_liveness
    }

    /// Deliver committed room events: hints, room-post production, invite
    /// notices, and the lifecycle and seat-post wake intents the events recorded.
    /// Core's ROOM stream consumer calls this once per announced event. Every
    /// step is idempotent, so a redelivered announcement repeats them safely. A
    /// production error is returned after the other steps have run, so the
    /// consumer negatively acknowledges and the stream redelivers the event.
    /// `caller` is the room operation's caller recorded with the announcement,
    /// or `None` for events appended on nobody's behalf; only invite notices
    /// read it, and an invite is never announced without one.
    pub async fn process_room_delivery(
        self: &Arc<Self>,
        caller: Option<prefrontal_core_store::bus_outbox::RoomAnnounceContext>,
        room_id: String,
        snapshot: RoomSnapshot,
        events: Vec<RoomEventRecord>,
    ) -> Result<(), String> {
        prefrontal_core::write_ledger::store_labelled(
            "rooms.deliver",
            self.process_room_delivery_labelled(caller, room_id, snapshot, events),
        )
        .await
    }

    async fn process_room_delivery_labelled(
        self: &Arc<Self>,
        caller: Option<prefrontal_core_store::bus_outbox::RoomAnnounceContext>,
        room_id: String,
        snapshot: RoomSnapshot,
        events: Vec<RoomEventRecord>,
    ) -> Result<(), String> {
        let hinted = self.rooms.record_room_hints(&snapshot, &events);
        let produced = match produce_room_posts(&self.store, &snapshot) {
            Ok(_) => Ok(()),
            Err(error) => Err(format!("room-post production failed: {error}")),
        };
        let invite_notices = match &caller {
            Some(caller) => self.deliver_room_invite_notices(&caller.caller, &snapshot, &events),
            None if events
                .iter()
                .any(|event| event.kind == RoomEventKind::Invite) =>
            {
                eprintln!(
                    "[rooms] invite in room {room_id} was announced without its caller; no notice sent"
                );
                Ok(())
            }
            None => Ok(()),
        };
        self.rooms.enqueue_room_removal_notices(&snapshot, &events);
        self.dispatch_recorded_lifecycle_wake_intents(&room_id, &snapshot, &events)
            .await;
        hinted.and(produced).and(invite_notices)
    }

    async fn dispatch_room_deadline_outcome(
        &self,
        room_id: &str,
        snapshot: &RoomSnapshot,
        events: &[RoomEventRecord],
    ) {
        if events.is_empty() {
            return;
        }
        if let Err(error) = self.rooms.record_room_hints(snapshot, events) {
            eprintln!("[rooms] room hint recording failed: {error}");
        }
        match produce_room_posts(&self.store, snapshot) {
            Ok(_) => {}
            Err(error) => eprintln!("[rooms] room-post production failed: {error}"),
        }
        self.dispatch_recorded_lifecycle_wake_intents(room_id, snapshot, events)
            .await;
    }

    async fn run_rooms_deadline_sweep(self: &Arc<Self>, now: i64) {
        let room_ids = match self.store.rooms_with_due_deadlines(now) {
            Ok(room_ids) => room_ids,
            Err(e) => {
                eprintln!("[rooms] due deadline query failed: {e}");
                return;
            }
        };
        for room_id in room_ids {
            let outcome = match self
                .store
                .apply_due_room_transitions_with_events(&room_id, now)
            {
                Ok(outcome) => outcome,
                Err(e) => {
                    if let Some(outcome) = e.committed {
                        self.dispatch_room_deadline_outcome(
                            &room_id,
                            &outcome.snapshot,
                            &outcome.events,
                        )
                        .await;
                    }
                    eprintln!("[rooms] deadline driver failed for {room_id}: {}", e.error);
                    continue;
                }
            };
            self.dispatch_room_deadline_outcome(&room_id, &outcome.snapshot, &outcome.events)
                .await;
        }
    }

    /// Persist the host-owned artifact anti-footgun ceiling used by every
    /// `artifact.*` byte-ingress operation.
    fn set_artifacts_config_op(&self, params: Value) -> Result<Value, ManagerOpError> {
        let config = params.get("artifacts").unwrap_or(&params);
        let object = config
            .as_object()
            .ok_or_else(|| ManagerOpError::invalid("artifacts config must be an object"))?;
        for key in object.keys() {
            if key != "max_bytes" {
                return Err(ManagerOpError::invalid(format!(
                    "unknown artifacts key: {key}"
                )));
            }
        }
        if let Some(max_bytes) = object.get("max_bytes") {
            if max_bytes.as_i64().is_none_or(|value| value <= 0) {
                return Err(ManagerOpError::invalid(
                    "artifacts.max_bytes must be a positive integer",
                ));
            }
        }
        self.store
            .save_module_config("artifacts", &params.to_string(), now_ms())
            .map_err(ManagerOpError::store)?;
        Ok(json!({ "ok": true }))
    }

    /// Persist the host-owned attachment ceiling used by `attachment.begin`.
    pub(crate) fn set_attachments_config_op(&self, params: Value) -> Result<Value, ManagerOpError> {
        self.attachments_runtime_set_config(params)
    }

    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    pub fn configure_push_sender_for_test(
        &mut self,
        lookup: Arc<dyn crate::callosum_consumer::PushTargetsLookup>,
    ) {
        self.push_sender = Arc::new(crate::push_sender::PushSender::with_authority(
            crate::push_sender::SharedPushTransport::new(Arc::new(
                LazyCallosumPushDeviceConsumer::new(
                    self.core_ctx.connection_file.clone(),
                    Arc::clone(&self.store),
                ),
            )),
            lookup,
            self.push_auth.clone(),
        ));
    }

    /// Swap in a recording transport. A test may only do this before the
    /// manager is shared, because the sender is replaced in place.
    #[cfg(any(test, feature = "test-support"))]
    pub fn configure_push_sender_transport_for_test(
        &mut self,
        lookup: Arc<dyn crate::callosum_consumer::PushTargetsLookup>,
        transport: Arc<dyn crate::push_sender::PushTransport>,
    ) {
        self.push_sender = Arc::new(crate::push_sender::PushSender::with_authority(
            crate::push_sender::SharedPushTransport::new(transport),
            lookup,
            self.push_auth.clone(),
        ));
    }

    /// Sender keys, phone acknowledgements and Auth-mode sealing for pushes.
    pub fn push_auth(&self) -> &Arc<crate::push_auth::PushAuth> {
        &self.push_auth
    }

    fn push_agent_attribution(
        &self,
        agent_id: &str,
    ) -> Option<crate::push_sender::PushAgentAttribution> {
        let agent = self.store.get_agent_row(agent_id).ok().flatten()?;
        Some(crate::push_sender::PushAgentAttribution {
            agent_id: agent.agent_id,
            agent_name: agent.name,
        })
    }

    fn ask_push_attribution(
        &self,
        ask: &AskRequest,
    ) -> Option<crate::push_sender::PushAgentAttribution> {
        self.ask_push_attribution_for_session(&ask.asker_session_id)
    }

    fn ask_push_attribution_for_session(
        &self,
        asker_session: &str,
    ) -> Option<crate::push_sender::PushAgentAttribution> {
        let head_session = match self.store.get_task_by_session(asker_session) {
            Ok(Some(task)) => task
                .parent_session_id
                .filter(|session| !session.is_empty())?,
            Ok(None) => asker_session.to_owned(),
            Err(_) => return None,
        };
        let agent_id = match self
            .store
            .resolve_live_agent_id_by_session_id(&head_session)
            .ok()?
        {
            prefrontal_core_store::agent_registry::ResolveSessionAgent::Live(agent_id) => agent_id,
            prefrontal_core_store::agent_registry::ResolveSessionAgent::NotFound
            | prefrontal_core_store::agent_registry::ResolveSessionAgent::Ambiguous => return None,
        };
        self.push_agent_attribution(&agent_id)
    }

    /// Pair form state with the record it versions. Reading the revision on both
    /// sides prevents a concurrent reopen from attaching a new revision to old answers.
    pub(crate) fn ask_delivery_snapshot(
        &self,
        candidate: &AskRequest,
    ) -> Result<
        Option<(AskRequest, Option<prefrontal_core::ask::form::AskForm>)>,
        prefrontal_core::ask::store::AskStoreError,
    > {
        let Some(form) = self.store.get_ask_form(&candidate.request_id)? else {
            return Ok(Some((candidate.clone(), None)));
        };
        let Some(ask) = self.store.get(&candidate.request_id)? else {
            return Ok(None);
        };
        let current = self.store.get_ask_form(&candidate.request_id)?;
        if current
            .as_ref()
            .is_none_or(|current| current.revision != form.revision)
        {
            return Ok(None);
        }
        Ok(Some((ask, current)))
    }

    pub async fn push_ask(
        &self,
        ask: &AskRequest,
        kind: crate::push_sender::PushKind,
        event_at_ms: i64,
        now: i64,
    ) {
        self.push_ask_with_key(ask, kind, event_at_ms, now, None, None, None, None)
            .await;
    }

    /// Return true when a room mention has an accepted receipt or presence suppresses it.
    pub async fn push_room_mention(
        &self,
        mention: &crate::push_sender::PlannedRoomMentionPush,
        now: i64,
    ) -> bool {
        let key = mention.dedupe_key();
        let agent = mention.author_agent_id.as_deref().unwrap_or_default();
        let (deliver, should_push) = self
            .presence_push_decision(&key, "mention", agent, now, None)
            .await;
        if let Err(error) = self.store.record_room_mention_delivery(
            &mention.room_id,
            mention.post_seq,
            crate::presence::delivery_name(deliver),
        ) {
            tracing::warn!(%error, "Cannot record room mention delivery");
        }
        if !should_push {
            return true;
        }
        let log_skip = |reason: &str| {
            crate::push_sender::log_room_mention_issue_once(
                &mention.room_id,
                &mention.post_seq.to_string(),
                reason,
                |line| eprintln!("{line}"),
            );
        };
        let read_accepted = || {
            self.store
                .ask_accepted_push_devices_for_key(&key, &key)
                .map_err(|error| {
                    log_skip(&format!("receipt_read_failed: {error}"));
                })
        };
        let Ok(already_accepted) = read_accepted() else {
            return false;
        };
        if !already_accepted.is_empty() {
            return true;
        }
        // Sealing can wait on the vault, so it runs before the delivery gate.
        let prepared = self
            .push_sender
            .prepare_room_mention(
                mention,
                now,
                crate::push_sender::DeviceFilter {
                    accepted: Some(&already_accepted),
                    only: None,
                },
            )
            .await;
        if prepared.devices().next().is_none() || prepared.roster_unavailable() {
            log_skip(&prepared.no_submission_reason(&already_accepted).unwrap());
            return false;
        }
        let _guard = self.ask_push_delivery_lock.lock().await;
        let Ok(accepted) = read_accepted() else {
            return false;
        };
        if !accepted.is_empty() {
            return true;
        }
        let no_submission = prepared.no_submission_reason(&accepted);
        let results = self.push_sender.deliver(prepared, now, &accepted).await;
        if let Some(reason) = no_submission {
            log_skip(&reason);
        } else {
            let failures = results
                .iter()
                .filter(|result| result.apns_status != "200")
                .map(|result| format!("{}: {}", result.device, result.apns_status))
                .collect::<Vec<_>>();
            if !failures.is_empty() {
                log_skip(&failures.join(", "));
            }
        }
        for result in results {
            self.record_push_results(&key, now, Some(&key), vec![result]);
        }
        read_accepted().is_ok_and(|accepted| !accepted.is_empty())
    }

    pub async fn push_ask_transition(
        &self,
        transition: &crate::push_sender::PlannedAskPush,
        now: i64,
    ) {
        self.push_ask_with_key(
            &transition.ask,
            transition.kind,
            transition.event_at_ms,
            now,
            transition.delivery_key.as_deref(),
            transition.form.as_ref(),
            transition.thread_update_text.as_deref(),
            transition.presence_target.as_ref(),
        )
        .await;
    }

    /// Tell the user's apps that the agent replied on a review: one push per
    /// review, collapsed under the review id, naming the agent, the file and
    /// how many notes have a reply from the agent waiting. Never the text.
    pub async fn push_review_replies(&self, review_id: &str, now: i64) {
        let review = match self.store.review_get(review_id) {
            Ok(Some(review)) => review,
            Ok(None) => return,
            Err(error) => {
                eprintln!("[push] review {review_id} read failed: {error}");
                return;
            }
        };
        let replied = crate::reviews::notes_with_agent_reply_waiting(&review);
        if replied == 0 {
            return;
        }
        let attribution = self.push_agent_attribution(&review.agent_id);
        let prepared = self
            .push_sender
            .prepare_review_reply(
                review_id,
                now,
                now,
                attribution.as_ref(),
                &crate::reviews::subject_name(&review),
                replied,
            )
            .await;
        for result in self
            .push_sender
            .deliver(prepared, now, &std::collections::HashSet::new())
            .await
        {
            if result.apns_status != "200" {
                eprintln!(
                    "[push] review {review_id} reply push to {}: {}",
                    result.device, result.apns_status
                );
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn push_ask_with_key(
        &self,
        ask: &AskRequest,
        kind: crate::push_sender::PushKind,
        event_at_ms: i64,
        now: i64,
        delivery_key: Option<&str>,
        form_snapshot: Option<&prefrontal_core::ask::form::AskForm>,
        thread_update_text: Option<&str>,
        presence_target: Option<&prefrontal_core_store::presence_delivery::AskPresenceTarget>,
    ) {
        self.push_ask_to_devices(
            ask,
            kind,
            event_at_ms,
            now,
            delivery_key,
            form_snapshot,
            thread_update_text,
            presence_target,
            None,
        )
        .await;
    }

    /// Send one ask push, restricted to the phones in `only` when given, and
    /// report the reached receipt keys, or that presence held the push.
    ///
    /// Sealing can wait on the vault, so it runs before the delivery gate and
    /// skips phones that already hold an accepted receipt. Concurrent dispatch
    /// retries can plan before the first submission completes, so the durable
    /// receipts are read again under one send gate before contacting Callosum:
    /// a device that already holds an accepted or possibly-sent receipt for
    /// this key is not sent it again. Receipts are per device: a phone whose
    /// earlier attempt failed is retried even when another phone already
    /// accepted the same key, and a phone paired since then is sent to.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn push_ask_to_devices(
        &self,
        ask: &AskRequest,
        kind: crate::push_sender::PushKind,
        event_at_ms: i64,
        now: i64,
        delivery_key: Option<&str>,
        form_snapshot: Option<&prefrontal_core::ask::form::AskForm>,
        thread_update_text: Option<&str>,
        presence_target: Option<&prefrontal_core_store::presence_delivery::AskPresenceTarget>,
        only: Option<&std::collections::HashSet<String>>,
    ) -> Option<crate::push_redispatch::AskPushOutcome> {
        if ask.recipient_kind == prefrontal_core::ask::types::AskRecipientKind::User
            && matches!(
                kind,
                crate::push_sender::PushKind::Delivery | crate::push_sender::PushKind::ThreadUpdate
            )
        {
            let agent = self
                .store
                .ask_presence_agent(&ask.request_id)
                .ok()
                .flatten()
                .unwrap_or_default();
            if !self
                .presence_push_decision(&ask.request_id, "ask", &agent, now, presence_target)
                .await
                .1
            {
                return Some(crate::push_redispatch::AskPushOutcome::PresenceHeld);
            }
        }
        let log_issue = |reason: &str| {
            if kind == crate::push_sender::PushKind::Delivery {
                if let Some(key) = delivery_key {
                    crate::push_sender::log_delivery_issue_once(key, reason, |line| {
                        eprintln!("{line}")
                    });
                    return;
                }
            }
            eprintln!("[push] {}: {reason}", ask.request_id);
        };
        let read_accepted = || match delivery_key {
            Some(key) => self
                .store
                .ask_accepted_push_devices_for_key(&ask.request_id, key)
                .map_err(|error| {
                    log_issue(&format!("receipt_read_failed: {error}"));
                }),
            None => Ok(std::collections::HashSet::new()),
        };
        let already_accepted = read_accepted().ok()?;
        let attribution = matches!(
            kind,
            crate::push_sender::PushKind::Delivery | crate::push_sender::PushKind::ThreadUpdate
        )
        .then(|| self.ask_push_attribution(ask))
        .flatten();
        let form = match form_snapshot.map_or_else(
            || self.store.get_ask_form(&ask.request_id),
            |form| Ok(Some(form.clone())),
        ) {
            Ok(form) => form,
            Err(error) => {
                log_issue(&format!("form_read_failed: {error}"));
                return None;
            }
        };
        let prepared = self
            .push_sender
            .prepare_ask(
                ask,
                kind,
                event_at_ms,
                now,
                attribution.as_ref(),
                form.as_ref(),
                thread_update_text,
                crate::push_sender::DeviceFilter {
                    accepted: Some(&already_accepted),
                    only,
                },
            )
            .await;
        if prepared.roster_unavailable() {
            // No phone was tried. Recording no receipt keeps the delivery in
            // the first-send sweep and its pending retries due.
            return None;
        }
        let reached = prepared.devices().map(str::to_owned).collect();
        let banner = matches!(
            kind,
            crate::push_sender::PushKind::Delivery | crate::push_sender::PushKind::ThreadUpdate
        );
        let guard = if delivery_key.is_some() || banner {
            Some(self.ask_push_delivery_lock.lock().await)
        } else {
            None
        };
        // Sealing can take seconds, and the ask can settle meanwhile. Its
        // settlement pushes were planned when it settled, from the receipts
        // that existed then, so a banner sent now would never be retracted.
        if banner {
            match self.store.get(&ask.request_id) {
                Ok(Some(current)) if ask_settled(&current) => {
                    return Some(crate::push_redispatch::AskPushOutcome::Settled)
                }
                Ok(_) => {}
                Err(error) => {
                    log_issue(&format!("ask push skipped: reading the ask to check it is still open failed; the next plan pass retries: {error}"));
                    return None;
                }
            }
        }
        let accepted = read_accepted().ok()?;
        let mut issue = if kind == crate::push_sender::PushKind::Delivery {
            prepared.no_submission_reason(&accepted)
        } else {
            None
        };
        let results = self.push_sender.deliver(prepared, now, &accepted).await;
        let banner_shown = banner && crate::push_sender::results_show_banner(&results);
        if let Some(error) =
            self.try_record_push_results(&ask.request_id, now, delivery_key, results)
        {
            issue = Some(match issue {
                Some(reason) => format!("{reason}; receipt_write_failed: {error}"),
                None => format!("receipt_write_failed: {error}"),
            });
        }
        drop(guard);
        if let Some(reason) = issue {
            log_issue(&reason);
        }
        if banner_shown {
            // The ask may have settled while this banner was being submitted,
            // after its settlement was planned without it.
            self.retract_if_settled(&ask.request_id, now).await;
        }
        Some(crate::push_redispatch::AskPushOutcome::Reached(reached))
    }

    /// Send the retraction and resolution pushes for an ask that has settled.
    /// Boxed because these pushes go back through [`Self::push_ask_to_devices`].
    fn retract_if_settled<'a>(
        &'a self,
        request_id: &'a str,
        now: i64,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            let Ok(Some(ask)) = self.store.get(request_id) else {
                return;
            };
            if !ask_settled(&ask) {
                return;
            }
            for transition in crate::push_sender::settlement_transitions(ask) {
                self.push_ask_transition(&transition, now).await;
            }
        })
    }

    /// Record one receipt per push result.
    pub(crate) fn record_push_results(
        &self,
        record_id: &str,
        now: i64,
        delivery_key: Option<&str>,
        results: Vec<crate::push_sender::PushResult>,
    ) {
        if let Some(error) = self.try_record_push_results(record_id, now, delivery_key, results) {
            eprintln!("[push] delivery accounting failed for {record_id}: {error}");
        }
    }

    fn try_record_push_results(
        &self,
        record_id: &str,
        now: i64,
        delivery_key: Option<&str>,
        results: Vec<crate::push_sender::PushResult>,
    ) -> Option<String> {
        let mut failure = None;
        for result in results {
            if let Err(error) = self.store.record_ask_push_delivery_with_retry_policy(
                &prefrontal_core_store::AskPushDelivery {
                    ask_id: record_id.to_owned(),
                    device: result.device,
                    sent_at: now,
                    kind: result.accounting_kind,
                    apns_status: result.apns_status,
                    device_fingerprint: result.fingerprint,
                    device_name: Some(result.device_name),
                },
                delivery_key,
                result.retry_policy,
            ) {
                failure.get_or_insert_with(|| error.to_string());
            }
        }
        failure
    }

    fn observe_harness_canonical(&self, event: &CanonicalEvent) {
        self.attachments_runtime_observe_harness_canonical(event)
    }

    pub fn prepare_harness_subscription(&self, params: &Value) -> Result<String, ManagerOpError> {
        self.attachments_runtime_prepare_harness_subscription(params)
    }

    /// Poll the display-only ring without creating a session projection or consuming frames.
    /// A missing projection remains distinct from a projection that has not emitted display yet.

    pub async fn next_harness_v1_frame(&self, session_id: &str) -> Result<Vec<u8>, ManagerOpError> {
        let projection = self
            .harness_projection(session_id)
            .ok_or_else(|| ManagerOpError {
                code: "arm_not_attached",
                message: format!("session '{session_id}' has no attachment projection"),
            })?;
        let event = projection.next_event().await;
        harness_v1_event_body(&event).map_err(|error| ManagerOpError {
            code: "encode_failed",
            message: error.to_string(),
        })
    }

    fn harness_capabilities_op(&self, params: Value) -> Result<Value, ManagerOpError> {
        let session_id =
            crate::harness_controls::session_id(&params).map_err(|error| ManagerOpError {
                code: error.code,
                message: error.message,
            })?;
        self.resolve_harness_session(session_id);
        crate::harness_controls::dispatch(
            crate::harness_controls::OP_CAPABILITIES,
            params,
            self.store.as_ref(),
        )
        .map_err(|error| ManagerOpError {
            code: error.code,
            message: error.message,
        })
    }

    /// Persist and apply the operator-facing substrate routing block. Persist the
    /// unwrapped effective object so restart rehydration cannot silently parse an
    /// enveloped request as defaults.
    pub(crate) fn set_substrate_config_op(&self, params: Value) -> Result<Value, ManagerOpError> {
        self.llm_runner_consumer_runtime_set_substrate_config(params)
    }

    /// Apply the managed settings used by launches that run in a worktree.
    pub(crate) fn set_worktrees_config_op(&self, params: Value) -> Result<Value, ManagerOpError> {
        self.worktree_runtime_set_worktrees_config_op(params)
    }

    /// Replace the retention values for a test, in the shape the removed
    /// `retention` settings block had.
    #[cfg(test)]
    pub(crate) fn set_retention_config_op(&self, params: Value) -> Result<Value, ManagerOpError> {
        let config = retention_aging_config_from_json(&params).map_err(ManagerOpError::invalid)?;
        *self
            .aging_retention_config
            .lock()
            .expect("retention config poisoned") = config;
        Ok(json!({ "ok": true }))
    }

    /// Last applied daemon settings for the user and served projects.
    pub fn core_config_files(&self) -> &Arc<crate::core_config::AppliedSettings> {
        &self.core_ctx.core_config
    }

    /// Install an isolated settings source before a test serves any requests.
    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    pub fn use_core_config_files_for_test(
        &mut self,
        settings: crate::core_config::AppliedSettings,
    ) {
        self.update_core_context(|ctx| ctx.core_config = Arc::new(settings));
    }

    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    pub fn use_web_search_plexus_for_test(
        &mut self,
        plexus: Arc<dyn crate::web_search_relay::PlexusToolCall>,
    ) {
        self.web_search_plexus = plexus;
    }

    /// Run a full rebuild only on an explicit maintenance-window request.
    fn store_vacuum_op(&self) -> Result<Value, ManagerOpError> {
        self.store
            .vacuum()
            .map_err(|error| ManagerOpError::store(error.to_string()))?;
        Ok(json!({ "ok": true }))
    }

    /// True if `method` is a manager-domain op this runtime serves (the async path,
    /// routed BEFORE the sync store dispatch).
    pub fn handles(method: &str) -> bool {
        if crate::inbox::phone::handles(method)
            || crate::head_reader::handles(method)
            || agent_details_dispatch::handles(method)
            || method == crate::workspace_document::OP
            || method == crate::window_check::OP
            || method == crate::agent_registry_ops::OP_SET_PERSONA
            || method == crate::runner_head::OP_SET_MODEL
            || method == crate::runner_head::OP_FLUSH
            || method == crate::runner_head::OP_PENDING_CHANGES
            || method == crate::runner_head::OP_SWITCH_HARNESS
            || method == crate::runner_head::OP_LOCATE
            || method == crate::runner_head_refresh::OP_REFETCH_ALL
            || method == "attribution.read"
        {
            return true;
        }
        if crate::codemode_scope::handles(method) || crate::harness_delivery_ops::handles(method) {
            return true;
        }
        if work_view_render::handles(method)
            || method == crate::inbox::chat::OP
            || crate::persona_flows_ops::handles(method)
            || crate::flow_sinks::handles_board(method)
            || crate::flow_notice::handles(method)
            || crate::module_notice::handles(method)
            || method == crate::digest_events::OP
            || method == crate::flow_wait_resolve::OP
            || method == crate::work_unsettled::OP
            || method == crate::work_status::OP
        {
            return true;
        }
        matches!(
            method,
            crate::runner_head::OP_START
                | crate::runner_head::OP_FRESH_SESSION
                | crate::runner_head::OP_IMPORT_HISTORY
                | crate::runner_head::OP_INSTALL_VIEW
                | "diagnostics.writes_census"
                | crate::diagnostics_findings::OP
                | crate::agent_sync::OP_FOR_HOST_SESSION
                | crate::harness_controls::OP_CAPABILITIES
                | "manager.status"
                | "athena.consult"
                | "athena.list_consults"
                | "athena.get_consult"
                | "athena.spec_status"
                | "athena.cancel"
                | "athena.pause"
                | "athena.resume"
                | athena_render::OP_RENDER_VIEW
                | athena_render::OP_CANCEL_VIEW
                | "observe.recent_runs"
                | "manager.launch"
                | "manager.adopt_operator_launch"
                | "manager.retry_queued_launch"
                | "work.resolve_alias"
                | "work.list_scoped"
                | "work.show_composite"
                | crate::work_delegations::OP_DELEGATIONS
                | "store.vacuum"
                | "manager.get_task"
                | "manager.list_tasks_for_parent"
                | "manager.get_result"
                | "manager.finalize"
                | "work.settle"
                | "work.restamp"
                | "work.rescore"
                | "work.integrate"
                | "work.unblock"
                | "manager.discard"
                | "manager.cancel"
                | "manager.pause"
                | "manager.resume"
                | "manager.prompt"
                | "manager.gate_eval"
                | "manager.get_intent"
                | "manager.run_sweep"
                | "manager.run_inbox_pass"
                | "manager.task_state"
                | "manager.force_state"
                | "evidence.open_gather"
                | "evidence.close_gather"
                | "evidence.get_gather"
                | "llm.oneshot"
                | "wake.author"
                | "projects.overview"
                | crate::session_notice::auth::OP
                | crate::scope_bind_proof::OP
                | crate::scope_owner::describe_agent::OP
                | prefrontal_base::worker_describe::OP
                | "work.graph"
                | crate::work_score_report::OP
                | crate::peer_thread::OP
                | crate::presence_delivery::OP
                | prefrontal_base::awaited_work::approvals::READ
                | prefrontal_base::awaited_work::approvals::WATCH
                | crate::page_bundle::OP
                | crate::user_commands::INVOKE
                | crate::user_commands::STATUS
        ) || crate::persona::wire::handles(method)
    }

    pub fn session_service(&self) -> crate::entorhinal_sessions::SubcSessionService {
        crate::entorhinal_sessions::SubcSessionService {
            connection_file: self.core_ctx.connection_file.clone(),
            project_root: self.core_ctx.project_root.clone(),
            catalog_consumer: Arc::clone(&self.core_ctx.catalog_consumer),
        }
    }

    fn require_live_tool_catalog(
        &self,
        substrate: &str,
    ) -> Result<crate::persona::ToolCatalog, ManagerOpError> {
        if substrate != "opencode" {
            return Ok(crate::persona::ToolCatalog {
                version: "prefrontal-tool-provider".to_string(),
                tools: tool_provider::tool_provider_tools()
                    .into_iter()
                    .map(|tool| tool.name)
                    .collect(),
                mcp_tools: BTreeSet::new(),
            });
        }
        if let Some(catalog) = self
            .live_tool_catalog
            .lock()
            .expect("live tool catalog lock poisoned")
            .clone()
        {
            return Ok(catalog);
        }
        if !self
            .tool_catalog_unavailable_logged
            .swap(true, Ordering::Relaxed)
        {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: OpenCode persona dispatch refused: authoritative host tool catalog is unavailable"
            );
        }
        Err(ManagerOpError {
            code: crate::persona::wire::codes::TOOL_CATALOG_UNAVAILABLE,
            message: "authoritative live tool catalog is unavailable".to_string(),
        })
    }

    async fn refresh_persona_module_catalog(&self) {
        let result = self.shared_ctx.route_client.module_catalog().await;
        let _ = self.persona.record_persona_module_catalog(result);
    }

    /// Routing's `model_fact` answer for one provider/model pair, if one is
    /// cached and younger than [`MODEL_FACT_CACHE_TTL`].
    fn cached_route_model_fact(&self, provider_id: &str, model_id: &str) -> Option<RouteModelFact> {
        self.model_fact_cache
            .lock()
            .expect("model fact cache poisoned")
            .get(&(provider_id.to_string(), model_id.to_string()))
            .filter(|cached| cached.resolved_at.elapsed() <= MODEL_FACT_CACHE_TTL)
            .map(|cached| cached.fact.clone())
    }

    /// Store one answer routing gave, dropping expired entries and, at the
    /// size cap, the oldest entry.
    fn remember_route_model_fact(&self, provider_id: &str, model_id: &str, fact: RouteModelFact) {
        let key = (provider_id.to_string(), model_id.to_string());
        let mut cache = self
            .model_fact_cache
            .lock()
            .expect("model fact cache poisoned");
        cache.retain(|_, cached| cached.resolved_at.elapsed() <= MODEL_FACT_CACHE_TTL);
        if cache.len() >= MAX_MODEL_FACT_CACHE_ENTRIES && !cache.contains_key(&key) {
            if let Some(oldest) = cache
                .iter()
                .min_by_key(|(_, cached)| cached.resolved_at)
                .map(|(key, _)| key.clone())
            {
                cache.remove(&oldest);
            }
        }
        cache.insert(
            key,
            CachedModelFact {
                resolved_at: Instant::now(),
                fact,
            },
        );
    }

    /// Every model routing's live catalog knows, as sorted `provider/model`
    /// keys. A runner-hosted head's tools use it where an OpenCode head's
    /// plugin used its host's model discovery.
    pub async fn routing_catalog_model_keys(&self) -> Result<Vec<String>, String> {
        self.core_ctx
            .route_cooldown_recorder
            .catalog_model_keys()
            .await
    }

    pub(crate) fn routing_recorder(&self) -> Arc<dyn RouteCooldownRecorder> {
        Arc::clone(&self.core_ctx.route_cooldown_recorder)
    }

    /// Replace the routing client this runtime reads model facts and catalog
    /// text from, for tests outside this crate that have no routing daemon.
    #[doc(hidden)]
    pub fn use_route_cooldown_recorder_for_test(
        &mut self,
        recorder: Arc<dyn RouteCooldownRecorder>,
    ) {
        self.update_core_context(|ctx| ctx.route_cooldown_recorder = recorder);
    }

    /// Routing's live facts for one model, served from the shared cache when
    /// fresh. An error (routing unreachable or refusing) is returned to the
    /// caller and never cached, so the next read asks routing again.
    async fn route_model_fact(
        &self,
        provider_id: &str,
        model_id: &str,
    ) -> Result<RouteModelFact, String> {
        if let Some(fact) = self.cached_route_model_fact(provider_id, model_id) {
            return Ok(fact);
        }
        let fact = self
            .core_ctx
            .route_cooldown_recorder
            .model_fact(provider_id, model_id)
            .await?;
        self.remember_route_model_fact(provider_id, model_id, fact.clone());
        Ok(fact)
    }

    /// Synchronous persona fact resolution for callers that cannot await. A
    /// cached routing fact answers without blocking; only a cache miss blocks
    /// this worker thread on the (bounded) routing call. The wire handler uses
    /// [`Self::resolve_persona_runtime_facts_async`] instead.
    fn resolve_persona_runtime_facts(
        &self,
        params: &Value,
        route_session: Option<&str>,
    ) -> crate::persona::ops::PersonaRuntimeFacts {
        let Some((provider_id, model_id, inbound)) = PersonaService::persona_model_request(params)
        else {
            return self
                .persona
                .persona_runtime_facts_from_lookup(None, route_session);
        };
        let lookup = match self.cached_route_model_fact(provider_id, model_id) {
            Some(fact) => Ok(fact),
            None => match tokio::runtime::Handle::try_current() {
                Ok(handle)
                    if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread =>
                {
                    tokio::task::block_in_place(|| {
                        handle.block_on(self.route_model_fact(provider_id, model_id))
                    })
                }
                _ => Err("routing lookup requires a multi-thread runtime".to_string()),
            },
        };
        self.persona.persona_runtime_facts_from_lookup(
            Some((provider_id, model_id, inbound, lookup)),
            route_session,
        )
    }

    /// Persona fact resolution for async callers: the routing lookup is
    /// awaited, so no runtime worker thread is parked while routing answers.
    async fn resolve_persona_runtime_facts_async(
        &self,
        params: &Value,
        route_session: Option<&str>,
    ) -> crate::persona::ops::PersonaRuntimeFacts {
        let Some((provider_id, model_id, inbound)) = PersonaService::persona_model_request(params)
        else {
            return self
                .persona
                .persona_runtime_facts_from_lookup(None, route_session);
        };
        let lookup = self.route_model_fact(provider_id, model_id).await;
        self.persona.persona_runtime_facts_from_lookup(
            Some((provider_id, model_id, inbound, lookup)),
            route_session,
        )
    }

    /// Dispatch one persona wire op with the transport-derived authenticated
    /// session identity (the route BIND identity; never a param). The wire
    /// skeleton routes persona ops here BEFORE the generic manager branch so
    /// the actor context survives; persona ops reached through the generic
    /// [`ManagerRuntime::dispatch`] carry no identity and are rejected with
    /// the `unauthenticated` envelope.
    pub fn dispatch_persona(
        &self,
        method: &str,
        params: Value,
        route_session: Option<&str>,
    ) -> Value {
        self.dispatch_persona_with_project(method, params, route_session, None)
    }

    pub fn dispatch_persona_with_project(
        &self,
        method: &str,
        params: Value,
        route_session: Option<&str>,
        project_root: Option<&std::path::Path>,
    ) -> Value {
        self.dispatch_persona_with_live_catalog(method, params, route_session, project_root, None)
    }

    /// The wire handler's form of [`Self::dispatch_persona_with_project`]: the
    /// routing model-fact lookup is awaited here, before the synchronous persona
    /// dispatch runs, so a persona op never parks a runtime worker thread on a
    /// routing round trip.
    pub async fn dispatch_persona_with_project_async(
        &self,
        method: &str,
        params: Value,
        route_session: Option<&str>,
        project_root: Option<&std::path::Path>,
    ) -> Value {
        let facts = self
            .resolve_persona_runtime_facts_async(&params, route_session)
            .await;
        self.dispatch_persona_with_live_catalog(
            method,
            params,
            route_session,
            project_root,
            Some(facts),
        )
    }

    /// Admit a persona op against the live tool catalog of the executor it
    /// targets, then dispatch it. `facts` are runtime facts the caller already
    /// resolved; `None` resolves them here.
    fn dispatch_persona_with_live_catalog(
        &self,
        method: &str,
        params: Value,
        route_session: Option<&str>,
        project_root: Option<&std::path::Path>,
        facts: Option<crate::persona::ops::PersonaRuntimeFacts>,
    ) -> Value {
        // The context identifies the executor that will consume this material.
        // OpenCode admission waits for its host inventory, not the module inventory.
        let substrate = params
            .pointer("/context/harness/id")
            .and_then(Value::as_str)
            .unwrap_or("opencode");
        let live = match self.require_live_tool_catalog(substrate) {
            Ok(catalog) => Some(catalog),
            Err(error)
                if method == crate::persona::wire::OP_MATERIAL
                    && route_session.is_some()
                    && crate::persona::wire::PersonaMaterialRequest::parse(&params).is_ok_and(
                        |request| {
                            matches!(request.target, crate::persona::PersonaTarget::Role { .. })
                        },
                    ) =>
            {
                return crate::persona::wire::WireError::new(error.code, error.message).envelope();
            }
            Err(_) => None,
        };
        self.dispatch_persona_with_facts(
            method,
            params,
            route_session,
            project_root,
            live.as_ref(),
            facts,
        )
    }

    /// Like [`dispatch_persona_with_project`] but also forwards the host-supplied
    /// tool catalog so persona manifests declaring tools can be validated.
    pub fn dispatch_persona_with_project_and_catalog(
        &self,
        method: &str,
        params: Value,
        route_session: Option<&str>,
        project_root: Option<&std::path::Path>,
        tool_catalog: Option<&crate::persona::ToolCatalog>,
    ) -> Value {
        self.dispatch_persona_with_facts(
            method,
            params,
            route_session,
            project_root,
            tool_catalog,
            None,
        )
    }

    async fn athena_render_view_op(
        self: &Arc<Self>,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        let operation = req_str(&params, "operation")?;
        let now = params
            .get("nowMs")
            .or_else(|| params.get("now_ms"))
            .and_then(Value::as_f64)
            .filter(|value| value.is_finite())
            .ok_or_else(|| ManagerOpError::invalid("athena.render_view requires finite nowMs"))?;
        let consult_id = opt_str(&params, "consultId").or_else(|| opt_str(&params, "consult_id"));
        let reply = match operation.as_str() {
            "list" => self
                .campaign
                .consult_runtime_athena_list_glance(self.campaign_ports(), &params)?,
            "detail" => match self
                .campaign
                .consult
                .get_query(self.as_ref(), params.clone())
            {
                Ok(reply) => reply,
                Err(error) if athena_consult_not_found(&error.message) => {
                    return Ok(json!({
                        "rendered_text": athena_render::render_not_found(
                            consult_id.as_deref().unwrap_or("unknown")
                        ),
                    }));
                }
                Err(error) => return Err(error),
            },
            "spec_status" => self.campaign.spec.status(self.as_ref(), params.clone())?,
            other => {
                return Err(ManagerOpError::invalid(&format!(
                    "athena.render_view operation '{other}' is unknown"
                )));
            }
        };
        athena_render::dispatch(
            athena_render::OP_RENDER_VIEW,
            &json!({
                "operation": operation,
                "now_ms": now,
                "consult_id": consult_id,
                "reply": reply,
            }),
        )
        .map_err(|error| ManagerOpError {
            code: error.code,
            message: error.message,
        })
    }

    async fn athena_cancel_view_op(
        self: &Arc<Self>,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        let consult_id = req_str(&params, "consultId")?;
        match self
            .campaign
            .athena_cancel_op(self.owned_campaign_ports(), params)
            .await
        {
            Ok(reply) => athena_render::dispatch(
                athena_render::OP_RENDER_VIEW,
                &json!({
                    "operation": "cancel",
                    "consult_id": consult_id,
                    "reply": reply,
                }),
            )
            .map_err(|error| ManagerOpError {
                code: error.code,
                message: error.message,
            }),
            Err(error) if athena_consult_not_found(&error.message) => Ok(json!({
                "rendered_text": athena_render::render_not_found(&consult_id),
            })),
            Err(error) => Err(error),
        }
    }

    /// Dispatch one manager op. Returns the JSON `result` value, or an error string
    /// the caller maps to an Error frame.
    pub async fn dispatch(
        self: &Arc<Self>,
        method: &str,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        if prefrontal_base::awaited_work::approvals::handles(method) {
            return Err(ManagerOpError {
                code: prefrontal_base::awaited_work::approvals::OPERATOR_REQUIRED,
                message: "Only Alfonso Desktop on this computer, or an app or phone paired with it, can read waiting approvals.".into(),
            });
        }
        if method == crate::inbox::chat::OP {
            return Err(ManagerOpError {
                code: "not_permitted",
                message: crate::inbox::chat::not_permitted().message,
            });
        }
        if method == crate::agent_registry_ops::OP_SET_PERSONA {
            return Err(ManagerOpError {
                code: "operator_required",
                message: "agent.set_persona needs an operator route, such as the desktop or a local operator script. Nothing changed.".into(),
            });
        }
        if method == crate::window_check::OP {
            return Err(ManagerOpError {
                code: crate::window_check::OPERATOR_REQUIRED,
                message: crate::window_check::OPERATOR_REFUSAL.into(),
            });
        }
        if method == "attribution.read" {
            return self.attribution_read(params, None);
        }
        if method == crate::runner_head::OP_LOCATE {
            return self
                .runner_head_locate(params)
                .map_err(|error| ManagerOpError {
                    code: match error.code.as_str() {
                        "invalid_params" => "invalid_params",
                        "no_head" => "no_head",
                        "not_on_runner" => "not_on_runner",
                        _ => "runner_head_store",
                    },
                    message: error.message,
                });
        }
        if method == crate::head_reader::BOARD {
            return self
                .head_reader_board(params, None)
                .await
                .map_err(|error| ManagerOpError {
                    code: "head_reader_board_principal_required",
                    message: error.message,
                });
        }
        if crate::head_reader::handles(method) {
            return Err(ManagerOpError {
                code: "head_reader_operator_required",
                message: crate::head_reader::refusal_text("head_reader_operator_required").into(),
            });
        }
        if crate::inbox::phone::handles(method) {
            return crate::inbox::phone::dispatch(method, params, &self.store, false, now_ms());
        }
        if crate::module_notice::handles(method) {
            return self
                .dispatch_module_notice(None, method, params)
                .await
                .map_err(|e| ManagerOpError {
                    code: "notice.module_principal_refused",
                    message: e.message,
                });
        }
        if method == crate::session_notice::auth::OP {
            return self.dispatch_session_notice(None, params).await;
        }
        if crate::flow_notice::handles(method)
            || method == crate::work_unsettled::OP
            || crate::flow_sinks::handles_board(method)
        {
            // These ops admit only the principal the daemon attested for the
            // calling route. Internal dispatch has no route, so it passes no
            // principal and they refuse, whatever the request body claims.
            return heap_future(|| self.dispatch_flow_sink(None, method, params))
                .await
                .map_err(|e| ManagerOpError {
                    code: e.code,
                    message: e.message,
                });
        }
        // Every request polls its op beneath this frame. Ops with large futures are built
        // through heap_future so the frame holds a box for them rather than a stack slot
        // sized like each of them.
        let result = match method {
            crate::runner_head_refresh::OP_REFETCH_ALL => Err(ManagerOpError {
                code: "not_permitted",
                message: crate::runner_head_refresh::tool_refetch::OPERATOR_REFUSAL.into(),
            }),
            crate::runner_head::OP_SWITCH_HARNESS => self
                .runner_head_switch_harness(params, false)
                .await
                .map_err(|error| ManagerOpError {
                    code: "operator_required",
                    message: error.message,
                }),
            crate::flow_wait_resolve::OP => Err(ManagerOpError {
                code: "sink_principal_refused",
                message: "sink_principal_refused".into(),
            }),
            crate::digest_events::OP => self.dispatch_events_get(None, None, params),
            crate::harness_delivery_ops::STILL_CURRENT | crate::harness_delivery_ops::RECEIPT => {
                self.dispatch_harness_delivery(None, method, params)
                    .map_err(|error| ManagerOpError {
                        code: "unauthorized_caller",
                        message: error.message,
                    })
            }
            crate::codemode_scope::OPEN | crate::codemode_scope::CLOSE => {
                heap_future(|| self.dispatch_codemode_scope(None, method, params))
                    .await
                    .map_err(|error| ManagerOpError {
                        code: crate::carrier_ops::NOT_PERMITTED,
                        message: error.message,
                    })
            }
            "diagnostics.writes_census" => {
                crate::diagnostics_writes::writes_census(Arc::clone(&self.store), params).await
            }
            crate::diagnostics_findings::OP => self.diagnostics_findings_op(params).await,
            crate::agent_sync::OP_FOR_HOST_SESSION => {
                crate::agent_sync::for_host_session(self.store.as_ref(), params).map_err(|error| {
                    ManagerOpError {
                        code: if error.code == "invalid_request" {
                            "invalid_request"
                        } else {
                            "store_error"
                        },
                        message: error.message,
                    }
                })
            }
            crate::scope_bind_proof::OP => Err(ManagerOpError {
                code: crate::scope_bind_proof::UNAVAILABLE,
                message: crate::scope_bind_proof::unavailable().message,
            }),
            crate::harness_controls::OP_CAPABILITIES => self.harness_capabilities_op(params),
            "manager.launch" => heap_future(|| self.launch(params)).await,
            "manager.adopt_operator_launch" => {
                heap_future(|| self.adopt_operator_launch_op(params)).await
            }
            "manager.retry_queued_launch" => {
                heap_future(|| {
                    self.work
                        .retry_queued_launch(self.owned_work_ports(), params)
                })
                .await
            }
            work_view_render::OP_RENDER_SHOW => {
                self.work
                    .task_lifecycle_work_render_show(self.owned_work_ports(), params)
                    .await
            }
            work_view_render::OP_RENDER_SCOPED_LIST | work_view_render::OP_RENDER_VALUE => {
                work_view_render::dispatch(method, &params).map_err(|error| ManagerOpError {
                    code: error.code,
                    message: error.message,
                })
            }
            "work.list_scoped" => {
                let runtime = Arc::clone(self);
                tokio::task::spawn_blocking(move || {
                    runtime.work_surface_op("work.list_scoped", params)
                })
                .await
                .map_err(|error| ManagerOpError::store(error.to_string()))?
            }
            "work.show_composite" => {
                heap_future(|| {
                    self.work
                        .task_lifecycle_show_composite(self.owned_work_ports(), params)
                })
                .await
            }
            "work.resolve_alias" => self.work_surface_op(method, params),
            crate::work_delegations::OP_DELEGATIONS => {
                let activity = crate::session_lock!(self.work.candidacy, Candidacy)
                    .iter()
                    .map(|(session_id, candidacy)| {
                        (
                            session_id.clone(),
                            crate::work_delegations::SessionActivityOverlay {
                                last_activity_ms: candidacy.last_activity_ms,
                                last_tool:
                                    crate::task_lifecycle::worker_visibility::candidacy_last_tool(
                                        candidacy,
                                    ),
                            },
                        )
                    })
                    .collect();
                crate::work_delegations::dispatch(
                    params,
                    self.store.as_ref(),
                    &activity,
                    now_ms(),
                    self.work
                        .no_edits_since_launch_after_ms
                        .load(Ordering::Relaxed),
                )
                .map_err(|error| ManagerOpError {
                    code: error.code,
                    message: error.message,
                })
            }
            "store.vacuum" => self.store_vacuum_op(),
            "manager.task_state" => self.task_state_op(params), // read-only query (safe in prod)
            "manager.get_task" => self.get_task_op(params),
            "manager.list_tasks_for_parent" => self.list_tasks_for_parent_op(params),
            "manager.get_result" => self.get_result_op(params),
            "manager.finalize" => heap_future(|| self.finalize_op(params)).await,
            "work.settle" => heap_future(|| self.work_settle_op(params)).await,
            "work.restamp" => heap_future(|| self.work_restamp_op(params)).await,
            "work.rescore" => heap_future(|| self.work_rescore_op(params, None)).await,
            "work.integrate" => self.work_integrate_op_scoped(params).await,
            "work.unblock" => self
                .campaign
                .work_unblock_op(self.owned_campaign_ports(), params),
            "manager.discard" => heap_future(|| self.discard_op(params)).await,
            "manager.cancel" => heap_future(|| self.cancel_op(params)).await,
            "manager.pause" => {
                heap_future(|| self.work.pause_worker_op(self.work_context(), params)).await
            }
            "manager.resume" => {
                heap_future(|| {
                    self.work
                        .resume_worker_op(self.owned_work_context(), params)
                })
                .await
            }
            // Core-authored permission notices skip brief checks because their text is system content.
            // Strip the `permissionNotice` wire field so owners cannot bypass reference notes or refusals.
            "manager.prompt" => {
                let mut params = params;
                if let Some(object) = params.as_object_mut() {
                    object.remove("permissionNotice");
                }
                heap_future(|| self.prompt_op(params)).await
            }
            method if agent_details_dispatch::handles(method) => {
                self.dispatch_agent_details_read(method, params).await
            }
            crate::scope_owner::describe_agent::OP => {
                crate::scope_owner::describe_agent::describe_agent(&self.store, params).await
            }
            "work.graph" => {
                crate::work_graph_read::build_at(&self.store, params, self.work_view_now_ms())
            }
            crate::work_score_report::OP => {
                crate::work_score_report::build(Arc::clone(&self.store), params).await
            }
            crate::peer_thread::OP => crate::peer_thread::build(&self.store, params),
            crate::presence_delivery::OP => crate::presence_delivery::build(&self.store, params),
            crate::page_bundle::OP => self
                .page_bundle_op(params)
                .await
                .map_err(crate::page_bundle::op_error),
            crate::user_commands::INVOKE | crate::user_commands::STATUS => self
                .work
                .session_user_command_op(method, params, None)
                .await
                .map_err(|error| ManagerOpError {
                    code: "unauthorized_caller",
                    message: error.message,
                }),
            "manager.status" => self.status(),
            "wake.author" => heap_future(|| self.wake_author_op(params)).await,
            "llm.oneshot" => Err(ManagerOpError::invalid(
                "llm.oneshot must be served as a held-open stream",
            )),
            "athena.consult" => {
                let lane_id = opt_str(&params, "lane");
                let caller_session = opt_str(&params, "callerSession");
                let caller_harness =
                    opt_str(&params, "callerHarness").unwrap_or_else(|| "opencode".to_string());
                let result = heap_future(|| {
                    self.campaign
                        .athena_consult_op(self.owned_campaign_ports(), params)
                })
                .await?;
                if let (Some(lane_id), Some(caller_session), Some(consult_id)) = (
                    lane_id,
                    caller_session,
                    result
                        .get("consultID")
                        .or_else(|| result.get("consultId"))
                        .and_then(Value::as_str),
                ) {
                    self.store
                        .attach_board_lane(
                            &RoomIdentity::new(caller_harness, caller_session),
                            &lane_id,
                            consult_id,
                            now_ms(),
                        )
                        .map_err(|error| ManagerOpError::store(error.to_string()))?;
                }
                Ok(result)
            }
            "athena.list_consults" => self.campaign.consult.list_query(self.as_ref(), params),
            "athena.get_consult" => self.campaign.consult.get_query(self.as_ref(), params),
            "athena.spec_status" => self.campaign.spec.status(self.as_ref(), params),
            athena_render::OP_RENDER_VIEW => self.athena_render_view_op(params).await,
            athena_render::OP_CANCEL_VIEW => {
                heap_future(|| self.athena_cancel_view_op(params)).await
            }
            crate::workspace_document::OP => Err(crate::workspace_document::unauthorized()),
            prefrontal_base::worker_describe::OP => {
                Err(prefrontal_base::worker_describe::unauthorized())
            }
            // Persona ops reached WITHOUT the authenticated route intercept:
            // direct dispatch carries no transport identity, so the arm
            // rejects with the `unauthenticated` envelope (returned as a
            // result value, per the persona wire error contract).
            // Every op `persona::wire::handles` claims takes this arm, so none
            // of them falls through to `unknown`.
            persona_op if crate::persona::wire::handles(persona_op) => {
                Ok(self.dispatch_persona(persona_op, params, None))
            }
            method if crate::persona_flows_ops::handles(method) => {
                // No transport actor is available on direct manager dispatch.
                Err(ManagerOpError {
                    code: "unauthenticated",
                    message: "route identity required".into(),
                })
            }
            "athena.cancel" => {
                heap_future(|| {
                    self.campaign
                        .athena_cancel_op(self.owned_campaign_ports(), params)
                })
                .await
            }
            "athena.pause" => {
                heap_future(|| {
                    self.campaign
                        .pause_consult_op(self.owned_campaign_ports(), params)
                })
                .await
            }
            "athena.resume" => {
                heap_future(|| {
                    self.campaign
                        .resume_consult_op(self.owned_campaign_ports(), params)
                })
                .await
            }
            "observe.recent_runs" => self.observe_recent_runs_op(params),
            // DIAGNOSTIC-ONLY (gated): reject on a production daemon.
            method if crate::diagnostic_ops::handles(method) && !diagnostics_enabled() => Err(
                ManagerOpError::invalid(&format!("{method} is diagnostic-only (disabled)")),
            ),
            "manager.gate_eval" => heap_future(|| self.gate_eval_op(params)).await,
            "manager.run_sweep" => heap_future(|| self.run_sweep_op()).await,
            // Diagnostics only: one inbox scheduler pass now, so a test can drive inbox
            // delivery without waiting for the recovery cadence.
            "manager.run_inbox_pass" => {
                let inbox_rows = self.run_inbox_scheduler_pass().await;
                Ok(json!({ "inboxRows": inbox_rows }))
            }
            "manager.force_state" => self.force_state_op(params),
            "manager.get_intent" => self.get_intent_op(params),
            "evidence.open_gather" => self.campaign.gather_evidence.debug_open(params),
            "evidence.close_gather" => self.campaign.gather_evidence.debug_close(params),
            "evidence.get_gather" => self.campaign.gather_evidence.debug_get(params),
            "projects.overview" => self.projects_overview_op().await,
            other => Err(ManagerOpError::unknown(other)),
        };
        self.recheck_queued_notices_after_mutation(method, None)
            .await;
        result
    }

    /// Serve `work.status` for an already-admitted owner.
    ///
    /// The scope arrived through `dispatch_with_scope`, so the owner is the
    /// daemon-stamped flow's agent or the head route's own agent, never a
    /// caller-supplied field. The state of each item comes from the same
    /// predicates `work show` and the idle-mason watchdog use.
    fn work_status_op(
        &self,
        scope: Option<&subc_protocol::scope::ScopeStamp>,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        let owner = crate::work_status::resolve_owner(self.store.as_ref(), scope, &params)
            .map_err(|error| ManagerOpError {
                code: error.code,
                message: error.message,
            })?;
        let store = Arc::clone(&self.store);
        let candidacy = self
            .work
            .candidacy
            .lock()
            .expect("candidacy poisoned")
            .clone();
        crate::work_status::reply(
            crate::work_status::Inputs {
                store: store.as_ref(),
                candidacy: &candidacy,
                now: now_ms(),
            },
            &owner,
            params,
        )
        .map_err(|error| ManagerOpError {
            code: error.code,
            message: error.message,
        })
    }

    /// Publish run scopes only for the daemon-attested Basal executor carrier.
    pub async fn dispatch_codemode_scope(
        &self,
        principal: Option<&subc_protocol::Principal>,
        method: &str,
        params: Value,
    ) -> Result<Value, subc_protocol::ErrorBody> {
        crate::codemode_scope::dispatch(
            self.store.as_ref(),
            self.core_ctx.core_config.as_ref(),
            crate::scope_owner::current_scope_owner(),
            self,
            principal,
            method,
            params,
            now_ms(),
        )
        .await
    }

    pub fn dispatch_events_get(
        &self,
        principal: Option<&subc_protocol::Principal>,
        scope: Option<&subc_protocol::scope::ScopeStamp>,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        crate::digest_events::dispatch(self.store.as_ref(), principal, scope, params).map_err(
            |error| ManagerOpError {
                code: if error.code == crate::digest_events::REFUSED {
                    crate::digest_events::REFUSED
                } else if error.code == "invalid_request" {
                    "invalid_request"
                } else {
                    "store_error"
                },
                message: error.message,
            },
        )
    }

    pub fn dispatch_chat_deliver(
        &self,
        gateway: &str,
        params: &Value,
        request_hash: &[u8; 32],
    ) -> Result<Value, subc_protocol::ErrorBody> {
        crate::inbox::chat::deliver(&self.store, gateway, params, request_hash, now_ms())
    }

    /// Dispatch transport requests without dropping their scope before relay
    /// admission. Internal callers with no incoming stamp still use `dispatch`.
    pub async fn dispatch_with_scope(
        self: &Arc<Self>,
        scope: Option<&subc_protocol::scope::ScopeStamp>,
        method: &str,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        if method == "manager.prompt"
            && params["backgroundTaskId"]
                .as_str()
                .is_some_and(|id| id.starts_with("acc_"))
        {
            return self.answer_tool_permission(scope, params).await;
        }
        let scorer = || {
            scope
                .filter(|stamp| stamp.kind == subc_protocol::scope::ScopeKind::Head)
                .and_then(|stamp| stamp.attributes.agent_id.clone())
        };
        match method {
            crate::work_status::OP => self.work_status_op(scope, params),
            "work.settle" => heap_future(|| self.work_settle_as(params, scorer())).await,
            "work.rescore" => heap_future(|| self.work_rescore_op(params, scorer())).await,
            "manager.discard" => heap_future(|| self.discard_as(params, scorer())).await,
            "manager.finalize" => heap_future(|| self.finalize_as(params, scorer())).await,
            // A request's whole op runs beneath this frame and the transport handler's; building
            // dispatch through heap_future keeps its large future out of both frames.
            _ => heap_future(|| self.dispatch(method, params)).await,
        }
    }

    /// check of whether basal is registered when it computes a tool surface.
    /// The daemon catalog's modules, from which the forwarding tools' current
    /// schemas are read (see [`crate::forwarding_provider::ServedTools`]).
    /// Seal (or reuse) the phone's bundle of one session's HTML page. The
    /// refusal keeps the provider's own code and detail.
    pub async fn page_bundle_op(&self, params: Value) -> Result<Value, subc_protocol::ErrorBody> {
        let port = Arc::clone(&self.page_provider.lock().expect("page provider poisoned"));
        crate::page_bundle::build(&self.store, port.as_ref(), params, now_ms() as i64).await
    }

    /// Replace the page collector `page.bundle` calls, for tests that answer
    /// the provider's frames themselves.
    #[doc(hidden)]
    pub fn set_page_provider_port(&self, port: Arc<dyn crate::page_bundle::PageProviderPort>) {
        *self.page_provider.lock().expect("page provider poisoned") = port;
    }

    /// Daemon connection file for management calls to sibling modules.
    pub fn connection_file(&self) -> &std::path::Path {
        &self.core_ctx.connection_file
    }

    pub fn core_display_port(
        &self,
    ) -> impl crate::forwarding_provider::tool_display::DisplayPort + use<> {
        crate::forwarding_provider::tool_display::core_port(
            self.connection_file(),
            self.catalog_consumer(),
        )
    }

    /// Core's data dir: the directory holding the store file. Prepared
    /// runner-head plans are recorded beside the store, never in a project.
    pub(crate) fn data_dir(&self) -> Option<&std::path::Path> {
        self.core_ctx
            .sqlite_path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
    }

    /// When the operator's launch hold was put in place, as UTC text, or `None`
    /// when there is no hold. The hold is a file named [`LAUNCH_HOLD_FILE`] in
    /// core's data dir: a maintenance window creates it from a terminal while
    /// every host is stopped and deletes it after, so no worker starts across
    /// module swaps. Checked on every launch, so it needs no restart.
    pub(crate) fn launch_hold_since(&self) -> Option<String> {
        let path = self.data_dir()?.join(LAUNCH_HOLD_FILE);
        let modified = std::fs::metadata(path).ok()?.modified().ok();
        Some(
            modified
                .map(chrono::DateTime::<chrono::Utc>::from)
                .map_or_else(
                    || "an unknown time".to_string(),
                    |at| at.format("%Y-%m-%d %H:%M UTC").to_string(),
                ),
        )
    }

    pub async fn daemon_catalog_modules(&self) -> Result<Vec<Value>, ManagerOpError> {
        read_daemon_catalog_modules(
            &self.core_ctx.connection_file,
            &self.core_ctx.catalog_consumer,
        )
        .await
    }

    pub fn entorhinal_changes(&self) -> Arc<crate::bus::entorhinal_changes::Changes> {
        Arc::clone(&self.entorhinal_changes)
    }

    pub fn catalog_consumer(&self) -> crate::catalog_follower::CatalogSlot {
        Arc::clone(&self.core_ctx.catalog_consumer)
    }

    pub(crate) fn subscription_hub(&self) -> &subscription_hub::SubscriptionHub {
        &self.core_ctx.subscription_hub
    }

    /// The observable assertion surface.
    /// Domain health for the daemon prober: ok unless a gauge crosses a stuck threshold.
    /// Distills the `status()` surface: a reply through the real dispatch path already
    /// proves liveness, so this only has to flag the WEDGED-BUT-ANSWERING states the
    /// prober cannot see from a round-trip: a handler stuck on one request, a completing
    /// backlog the recovery pass is not draining, or a deep unsettled-intent queue.
    /// Store read errors report degraded (a health probe must not mask a dying store).
    pub fn domain_health(&self) -> subc_client_rs::HealthReport {
        let mut report = self.domain_health_at(now_ms());
        self.cadence_panics.augment_health(&mut report);
        crate::lock_recovery::process().augment_health(&mut report);
        report
    }

    fn status(&self) -> Result<Value, ManagerOpError> {
        let obs = self
            .core_ctx
            .observable
            .lock()
            .expect("observable poisoned")
            .clone();
        let intent_count = self
            .store
            .count_intents()
            .map_err(|e| ManagerOpError::store(e.to_string()))?;
        // honest health: the unsettled finalization-intent depth (delivery pressure) +
        // the outcome_unknown reconcile depth, and the count of `completing` rows awaiting the
        // recovery pass (so a stuck-finalize is observable, not silent).
        let unsettled = self
            .store
            .count_unsettled_intents()
            .map_err(|e| ManagerOpError::store(e.to_string()))?;
        // A read failure propagates like the two counts around it: folding it to
        // zero made manager.status report an empty finalize backlog while the
        // rows could not be read at all.
        let completing_awaiting_recovery = self
            .store
            .list_non_terminal_tasks()
            .map(|tasks| {
                tasks
                    .iter()
                    .filter(|t| t.task_state.as_deref() == Some("completing"))
                    .count()
            })
            .map_err(|e| ManagerOpError::store(e.to_string()))?;
        let room_health = self
            .store
            .room_health_counts(now_ms())
            .map_err(|e| ManagerOpError::store(e.to_string()))?;
        // Split the candidacy map into HONEST buckets: `trackedSessions` is every session in the
        // map (the old `runningTasks`, which masked stuck tasks behind a healthy-looking count),
        // and `softGatedSessions` / `awaitingParentSessions` surface the stuck/blocked ones so a
        // health reader can see them rather than infer "all running".
        let (tracked_sessions, soft_gated_sessions, awaiting_parent_sessions) = {
            let map = crate::session_lock!(self.work.candidacy, Candidacy);
            let soft = map.values().filter(|c| c.soft_gate_since.is_some()).count();
            let awaiting = map.values().filter(|c| c.awaiting_parent).count();
            (map.len(), soft, awaiting)
        };
        let status_now = now_ms();
        let recovery_page = self
            .store
            .list_recovery_page(status_now, 1_000)
            .map_err(|error| ManagerOpError::store(error))?;
        let active_campaigns = recovery_page
            .consults
            .iter()
            .filter(|consult| matches!(consult.kind, ConsultKind::Spec))
            .count();
        let identity = crate::agent_identity_consumer::status(self.store.as_ref(), status_now)
            .map_err(ManagerOpError::store)?;
        let placement = self.store.agent_placement_snapshot().map_err(ManagerOpError::store)?
            .map(|p| {
                let success = self.core_ctx.projects_consumer.placement_last_success_ms()
                    .unwrap_or(0).max(p.last_success_ms);
                json!({"watermark":p.watermark,"lagMs":status_now.saturating_sub(success).max(0)+p.lag_ms})
            });
        Ok(json!({
            "agentIdentity":identity,
            "agentPlacement":placement,
            "lastEventSeq": obs.last_event_seq,
            "lastEventType": obs.last_event_type,
            "intentCount": intent_count,
            "sentPendingIntents": unsettled.sent_pending,
            "outcomeUnknownIntents": unsettled.outcome_unknown,
            "waitingOnRunIntents": unsettled.waiting_on_run,
            "sentPendingCritical": unsettled.sent_pending_critical,
            "outcomeUnknownCritical": unsettled.outcome_unknown_critical,
            "sentPendingCosmetic": unsettled.sent_pending_cosmetic,
            "outcomeUnknownCosmetic": unsettled.outcome_unknown_cosmetic,
            "completingAwaitingRecovery": completing_awaiting_recovery,
            "lastPollAt": obs.last_poll_at,
            "gateEvalsInFlight": obs.gate_evals_in_flight,
            "trackedSessions": tracked_sessions,
            "softGatedSessions": soft_gated_sessions,
            "awaitingParentSessions": awaiting_parent_sessions,
            "activeSubstrateSubscriptions": self.core_ctx.subscription_hub.active_subscriptions(),
            "substrateSubscriptionResubscribes": self.core_ctx.subscription_hub.resubscribe_count(),
            "activeRooms": room_health.active_rooms,
            "quarantinedRooms24h": room_health.quarantined_rooms_24h,
            "outstandingRoomHints": self.rooms.outstanding_room_hint_count(),
            "campaigns": {
                "active": active_campaigns,
            },
            // Accepted-but-unreplied gauge: inFlight / oldestInFlight{method,ageMs} /
            // receivedByMethod. A wedged handler shows up HERE by name (and in the ticker's
            // WARNs) instead of presenting as silent client-side timeouts.
            "requests": self.request_liveness.snapshot(),
        }))
    }

    /// True for directories that are obviously scratch space rather than projects:
    /// the conventional Unix temp roots plus whatever the runtime reports as its
    /// temp tree (e.g. `$TMPDIR` / `std::env::temp_dir()`, which on macOS lives
    /// under `/var/folders`). The projects overview skips these so a transient
    /// worktree under a temp dir never surfaces as a project on the phone.
    /// True when a directory is a WORKER WORKTREE rather than a project: the pool
    /// and per-task trees live under the worktrees root and are named `pool-N` or
    /// after the task that owns them. They carry sessions (a worker registers
    /// from inside its tree), so a topology projection that only filters temp
    /// paths can list them as projects. A worktree is a checkout of a project,
    /// not a separate project.
    pub(crate) fn is_worker_worktree_dir(directory: &str) -> bool {
        let normalized = directory.trim_end_matches('/');
        normalized.contains("/cortexkit/alfonso/worktrees/")
    }

    fn is_non_project_temp_dir(directory: &str) -> bool {
        let normalized = directory.trim_end_matches('/');
        let mut prefixes: Vec<String> = ["/tmp", "/private/tmp", "/var/tmp", "/var/folders"]
            .iter()
            .map(|prefix| prefix.to_string())
            .collect();
        let sys_temp = std::env::temp_dir();
        prefixes.push(sys_temp.to_string_lossy().trim_end_matches('/').to_string());
        if let Ok(canonical) = sys_temp.canonicalize() {
            prefixes.push(
                canonical
                    .to_string_lossy()
                    .trim_end_matches('/')
                    .to_string(),
            );
        }
        prefixes.iter().any(|prefix| {
            !prefix.is_empty()
                && (normalized == prefix || normalized.starts_with(&format!("{prefix}/")))
        })
    }

    /// Last-resort label for an agent that has neither a board-seat name nor a
    /// peer name: the project directory basename plus a short session suffix,
    /// e.g. `aft (…50Q)`. Guarantees the display name is never null and never a
    /// bare session id.
    fn derived_display_name(directory: &str, session_id: &str) -> String {
        let basename = std::path::Path::new(directory)
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
            .filter(|name| !name.is_empty())
            .unwrap_or_else(|| "project".to_string());
        let suffix: String = session_id
            .chars()
            .rev()
            .take(3)
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
            .collect();
        format!("{basename} (\u{2026}{suffix})")
    }

    /// `projects.overview`: the phone's top-level information architecture — every
    /// project the primary-session and agent registries know about, the agents
    /// (sessions) bound to each, and per-project attention counts. Read-only:
    /// plain store reads plus a best-effort ck-projects resolve. The client infers
    /// nothing; all resolution (display name, board room, lineage, attention) is
    /// done here from persisted state.
    async fn projects_overview_op(self: &Arc<Self>) -> Result<Value, ManagerOpError> {
        /// One (session, directory) binding merged across the primary-session
        /// and agent registries.
        #[derive(Default)]
        struct Binding {
            is_primary: bool,
            last_activity_ms: Option<i64>,
            peer_name: Option<String>,
            peer_harness: Option<String>,
        }

        // The evidence table supplies the directory and activity of primary sessions.
        let primary_sessions = self
            .store
            .list_primary_session_evidence()
            .map_err(ManagerOpError::store)?;
        // Agent registry: every live agent's session residence and the directory
        // hosting it, most recently updated first.
        let registry = self
            .store
            .registry_session_bindings()
            .map_err(ManagerOpError::store)?;

        // Merge each registry's view into (session, directory) bindings. A session
        // present in both registries under the same directory carries both
        // isPrimary (session evidence) and the agent's name and harness (agent registry).
        let mut bindings: BTreeMap<(String, String), Binding> = BTreeMap::new();
        for candidate in &primary_sessions {
            let entry = bindings
                .entry((candidate.session_id.clone(), candidate.directory.clone()))
                .or_default();
            entry.is_primary = true;
            entry.last_activity_ms = Some(candidate.last_activity_ms);
        }
        // The most recently updated agent wins per session, so the first binding
        // seen for a session supplies its name and harness.
        let mut agent_seen: BTreeSet<String> = BTreeSet::new();
        for agent in &registry {
            if !agent_seen.insert(agent.session_id.clone()) {
                continue;
            }
            let entry = bindings
                .entry((agent.session_id.clone(), agent.directory.clone()))
                .or_default();
            entry.peer_name = Some(agent.name.clone());
            entry.peer_harness = Some(agent.harness.clone());
        }

        // Distinct project directories, skipping obvious scratch (e.g. /tmp).
        let mut directories: BTreeSet<String> = BTreeSet::new();
        // session -> the project directories it is bound to (for ask attribution).
        let mut session_dirs: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        for (session_id, directory) in bindings.keys() {
            if Self::is_non_project_temp_dir(directory) || Self::is_worker_worktree_dir(directory) {
                continue;
            }
            directories.insert(directory.clone());
            session_dirs
                .entry(session_id.clone())
                .or_default()
                .insert(directory.clone());
        }

        // pendingAsks: user-recipient asks that are unanswered, not canceled, and
        // not auto-proceeded (the store predicate), attributed to the asker
        // session's project directory(ies).
        let mut pending_asks_by_dir: BTreeMap<String, i64> = BTreeMap::new();
        for ask in AskStore::list_pending_for_user(self.store.as_ref(), None)
            .map_err(ManagerOpError::store)?
        {
            if let Some(dirs) = session_dirs.get(&ask.asker_session_id) {
                for dir in dirs {
                    *pending_asks_by_dir.entry(dir.clone()).or_default() += 1;
                }
            }
        }

        // liveConsults: non-terminal consults grouped by caller directory.
        let live_consults_by_dir: BTreeMap<String, i64> = self
            .store
            .live_consult_counts_by_directory()
            .map_err(ManagerOpError::store)?
            .into_iter()
            .collect();

        let mut projects_json: Vec<Value> = Vec::new();
        for directory in &directories {
            // Agents bound to this directory.
            let mut agents: Vec<Value> = Vec::new();
            for ((session_id, bound_dir), binding) in &bindings {
                if bound_dir != directory {
                    continue;
                }
                let (display_name, display_name_source) = if let Some(name) = binding
                    .peer_name
                    .as_deref()
                    .filter(|name| !name.trim().is_empty())
                {
                    (name.to_string(), "peers")
                } else {
                    (Self::derived_display_name(directory, session_id), "derived")
                };

                let mut agent = json!({
                    "sessionId": session_id,
                    "displayName": display_name,
                    "displayNameSource": display_name_source,
                    "isPrimary": binding.is_primary,
                    "lastActivityMs": binding.last_activity_ms,
                    "boardRoomId": Value::Null,
                });
                // The primary-session registry predates residence rows and does not
                // retain harness, so its established OpenCode identity remains the
                // lookup input until a peer row supplies a more specific harness.
                let harness = binding.peer_harness.as_deref().unwrap_or(DEFAULT_HARNESS);
                if let Some(agent_id) = self
                    .store
                    .find_live_agent_id_by_residence_session(harness, session_id)
                    .map_err(ManagerOpError::store)?
                {
                    agent["agent_id"] = Value::String(agent_id);
                }
                // Broca lineage only when a harness is actually recorded for the
                // session (the agent's residence harness). A session with no
                // recorded harness omits the object rather than guessing a triple.
                if let Some(harness) = binding.peer_harness.as_deref() {
                    agent["brocaLineage"] = json!({
                        "projectRoot": directory,
                        "harness": harness,
                        "session": session_id,
                    });
                }
                agents.push(agent);
            }

            // Split the unsettled executions by whether the worker actually ran.
            //
            // Both classes leave an unsettled row, and counting them together
            // INVERTS the signal for the seats that most need help: a seat whose
            // launches are dying reads as a seat sitting on unreviewed deliveries,
            // so an operator deciding where to send work is told "they have review
            // debt, do not add more" when the truth is "their launches are broken".
            // That happened fleet-wide: one plugin schema fault killed masons at
            // boot, before they read their prompts, and left ten rows across three
            // seats that all read as delivered work.
            //
            // A task that terminalized with an error and never produced a session
            // never got far enough to deliver anything. Failed launches stay
            // visible as their own count, because losing launches is worth seeing;
            // they simply are not review debt.
            let unsettled = self
                .store
                .list_unsettled_work_executions(None, Some(directory.as_str()))
                .map_err(ManagerOpError::store)?;
            let (failed_launches, delivered_awaiting_settle): (Vec<_>, Vec<_>) = unsettled
                .into_iter()
                .partition(|execution| is_failed_launch(execution));
            let attention = json!({
                "pendingAsks": pending_asks_by_dir.get(directory).copied().unwrap_or(0),
                "deliveredAwaitingSettle": delivered_awaiting_settle.len() as i64,
                "failedLaunches": failed_launches.len() as i64,
                "liveConsults": live_consults_by_dir.get(directory).copied().unwrap_or(0),
            });

            // The overview may render the retained display root, but it must not
            // derive identity from that path or reach the authority on a read. The
            // durable rows consumed by this legacy projection do not expose a
            // complete snapshot yet, so absent identity is represented explicitly.
            projects_json.push(json!({
                "projectRoot": directory,
                "projectId": Value::Null,
                "agents": agents,
                "attention": attention,
            }));
        }

        Ok(json!({ "schema_version": 1, "projects": projects_json }))
    }

    fn observe_recent_runs_op(&self, params: Value) -> Result<Value, ManagerOpError> {
        let (before, limit) = parse_page_params(&params, "observe")?;
        let kind = params.get("kind").and_then(Value::as_str);
        if kind.is_some_and(|kind| !matches!(kind, "gather" | "oneshot")) {
            return Err(ManagerOpError::invalid(
                "observe.recent_runs kind must be gather or oneshot",
            ));
        }
        let mut rows = self
            .store
            .list_observe_runs(before, limit + 1, kind)
            .map_err(|error| ManagerOpError::store(error))?;
        let has_more = rows.len() > limit;
        rows.truncate(limit);
        let next_cursor = has_more
            .then(|| rows.last().map(|row| format!("observe:{}", row.ordinal)))
            .flatten();
        let runs = rows.iter().map(observe_run_row).collect::<Vec<_>>();
        let mut reply = json!({ "runs": runs });
        if let Some(cursor) = next_cursor {
            reply["nextCursor"] = json!(cursor);
        }
        Ok(reply)
    }

    pub(crate) fn work_surface_op(
        &self,
        method: &str,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        self.work
            .task_lifecycle_work_surface_op(self.work_context().ports, method, params)
    }

    pub(crate) async fn adopt_operator_launch_op(
        &self,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        self.work.task_lifecycle_adopt_operator_launch(params).await
    }

    /// Launch a task: record it (`recovery_state='live'`, pending) → dispatch a
    /// `create_session` effect to the owning provider → on a resolved sessionId, bind
    /// it (CAS) and mark the task running. The create-reconcile lost-ack
    /// recovery (session.list fallback) is the reconcile loop's job, not this op.
    pub(crate) async fn launch(self: &Arc<Self>, params: Value) -> Result<Value, ManagerOpError> {
        let lane_id = opt_str(&params, "lane");
        let work_item_id = opt_str(&params, "workItemId")
            .or_else(|| opt_str(&params, "workItemID"))
            .or_else(|| opt_str(&params, "work_item_id"));
        let parent_session_id = opt_str(&params, "parentSessionId");
        let result = self
            .work
            .task_lifecycle_launch(self.owned_work_ports(), params)
            .await?;
        if let (Some(lane_id), Some(work_item_id), Some(parent_session_id)) =
            (lane_id, work_item_id, parent_session_id)
        {
            self.store
                .attach_board_lane(
                    &RoomIdentity::new("opencode", parent_session_id),
                    &lane_id,
                    &work_item_id,
                    now_ms(),
                )
                .map_err(|error| ManagerOpError::store(error.to_string()))?;
        }
        Ok(result)
    }

    pub(crate) async fn materialize_pending_worktree(
        &self,
        task_id: &str,
    ) -> Result<WorktreeMaterialization, WorktreeMaterializeError> {
        self.worktree_runtime_materialize_pending_worktree(task_id)
            .await
    }

    /// Diagnostic seam (e2e): run ONE slow status sweep + the drains now (the e2e analog
    /// of the 30s cadences), so a test can deterministically drive the silent-crash net + the
    /// drains without waiting on the timers. (In production these run on independent cadences;
    /// here they run back-to-back for a deterministic single-call test driver.)
    async fn run_sweep_op(self: &Arc<Self>) -> Result<Value, ManagerOpError> {
        self.task_lifecycle_run_sweep_op().await
    }

    /// Diagnostic seam (e2e): force a task's persisted state token directly (simulates a
    /// crash that left a row mid-flight, e.g. `completing`, so a restart test can prove the
    /// rehydration normalization). Uses the same force_task_state recovery write.
    pub(crate) fn force_state_op(&self, params: Value) -> Result<Value, ManagerOpError> {
        self.work.task_lifecycle_force_state_op(params)
    }

    /// Diagnostic seam (e2e): read a task's persisted state + the in-flight slot count for
    /// its model, so a test can assert canonical-state + slot-release after recovery/crash.
    fn task_state_op(&self, params: Value) -> Result<Value, ManagerOpError> {
        self.work.task_lifecycle_task_state_op(params)
    }

    /// Diagnostic seam (e2e): read a durable effect-intent row by id so tests can assert the
    /// dispatcher settled the intended row, not just that a downstream side effect happened.
    fn get_intent_op(&self, params: Value) -> Result<Value, ManagerOpError> {
        let effect_id = req_str(&params, "effectId")?;
        let intent = self
            .store
            .get_intent(&effect_id)
            .map_err(|e| ManagerOpError::store(e.to_string()))?;
        match intent {
            Some(intent) => {
                Ok(serde_json::to_value(intent)
                    .map_err(|e| ManagerOpError::store(e.to_string()))?)
            }
            None => Ok(json!({ "found": false })),
        }
    }

    /// `manager.get_task` returns the complete task record and can include
    /// `awaitingParent` for a blocking ask. An unknown ID returns
    /// `{ "found": false }` rather than an operation error.
    pub(crate) fn get_task_op(&self, params: Value) -> Result<Value, ManagerOpError> {
        self.work
            .task_lifecycle_get_task_op(self.work_context().ports, params)
    }

    /// List tasks parented under `parentSessionId`. A paramless request preserves the original
    /// bare-array wire reply for old plugins. Supplying any list option selects the bounded envelope
    /// protocol; filtering and paging happen in SQLite before ask decoration and serialization.
    pub(crate) fn list_tasks_for_parent_op(&self, params: Value) -> Result<Value, ManagerOpError> {
        self.work.task_lifecycle_list_tasks_for_parent_op(params)
    }

    /// Read a task's result snapshot (the tool surface's `result_snapshot`, e.g.
    /// `background_output` result mode). Returns the `TaskResultRecord` or `{ "found": false }`.
    fn get_result_op(&self, params: Value) -> Result<Value, ManagerOpError> {
        self.work.task_lifecycle_get_result_op(params)
    }

    /// Start one release pass for due runner session release intents, unless
    /// one is still running.
    fn launch_runner_session_release_pass(self: &Arc<Self>) {
        static IN_FLIGHT: std::sync::OnceLock<Arc<AtomicBool>> = std::sync::OnceLock::new();
        let in_flight = IN_FLIGHT.get_or_init(Default::default);
        schedule_driver_contract::claim_and_spawn_single_flight(
            "runner_session_release",
            in_flight,
            {
                let rt = Arc::clone(self);
                move || async move {
                    let _ = rt.work.run_runner_session_release_pass().await;
                }
            },
        );
    }

    /// CANCEL a task (`background_finalize(cancel)`): stop the worker AND discard its worktree.
    /// Routes by current state: a TERMINAL task is a pure discard (stop is a no-op); an ACTIVE
    /// (pending/running) or DETACHED task is terminalized through the shared terminal core (which
    /// aborts the runner + wakes the parent), then its worktree+branch are force-removed. Mirrors
    /// TS `cancelTask({discardWorktree})` + `cancelDetachedTask` + the terminal→discard routing the
    /// consolidated `background_finalize` does.
    pub(crate) async fn cancel_op(
        self: &Arc<Self>,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        self.work
            .task_lifecycle_cancel_op(self.owned_work_ports(), params)
            .await
    }

    async fn read_work_transcript(&self, params: Value) -> Result<Value, ManagerOpError> {
        let session = req_str(&params, "session")?;
        let mut reply = self.work.read_session_transcript(params).await?;
        self.link_and_decorate_phone_message_turns(&session, &mut reply)?;
        Ok(reply)
    }

    /// manager.prompt: the background_prompt state router. Routes by the task's CANONICAL
    /// task_state (NOT session-presence or public status, which would steer a finalizing task) over
    /// every state it can have: STEER a running task / RESUME a detached one / REQUEUE a
    /// detached-pending / FOLLOW-UP a terminal one. A per-task `prompts_in_flight` RAII guard rejects
    /// a concurrent second prompt. The running-claim + prompt-intent are written in ONE store tx
    /// (claim_resume / claim_follow_up) so a crash cannot leave a running task with no prompt.
    pub(crate) async fn prompt_op(
        self: &Arc<Self>,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        self.work
            .task_lifecycle_prompt_op(self.owned_work_ports(), params)
            .await
    }

    pub(crate) fn projects_consumer(&self) -> Arc<dyn ProjectsConsumer> {
        self.core_ctx.projects_consumer.load()
    }

    /// Return the same swappable authority handle used by provider registration.
    pub fn shared_projects_consumer(&self) -> SharedProjectsConsumer {
        self.core_ctx.projects_consumer.clone()
    }

    /// Return the process-local holder shared by wire publishers and prefrontal's
    /// own external-event publisher.
    pub fn status_line_holder(&self) -> Arc<StatusLineHolder> {
        self.wake_external_events.status_line_holder_arc()
    }

    pub fn spawn_presence_watch(&self) -> tokio::task::JoinHandle<()> {
        let holder = self.status_line_holder();
        let connection_file = self.core_ctx.connection_file.clone();
        tokio::spawn(async move {
            crate::presence::follow(&connection_file, holder).await;
        })
    }

    pub(crate) async fn presence_push_decision(
        &self,
        item: &str,
        kind: &str,
        agent: &str,
        now: i64,
        ask_target: Option<&prefrontal_core_store::presence_delivery::AskPresenceTarget>,
    ) -> (cortexkit_presence::Deliver, bool) {
        let holder = self.status_line_holder();
        let decision = holder.presence.push_decision(item, kind, agent, now).await;
        holder.presence_changed();
        if let Err(error) = self.store.record_presence_delivery(
            kind,
            item,
            agent,
            crate::presence::delivery_name(decision.0),
            now,
            ask_target,
        ) {
            tracing::warn!(%error, item, kind, "Cannot record presence push decision");
        }
        decision
    }

    /// Schedule destructive cancel cleanup only after every runner abort is known settled. An empty
    /// intent list means the task never started and therefore has no worker that can race teardown.
    fn schedule_finalized_cancel_worktree_cleanup(
        &self,
        task_id: &str,
        known_abort_intent_ids: Option<&[String]>,
    ) -> bool {
        self.worktree_runtime_schedule_finalized_cancel_worktree_cleanup(
            task_id,
            known_abort_intent_ids,
        )
    }

    pub(crate) fn continue_cancel_worktree_cleanup_after_abort(&self, intent: &EffectIntent) {
        self.worktree_runtime_continue_cancel_worktree_cleanup_after_abort(intent)
    }

    /// Remove a finalized/discarded worktree off the async worker pool. The intent and result are
    /// stored in `worktree_json`, allowing the reclaim cadence to retry crashes and partial cleanup.
    pub(crate) fn schedule_worktree_removal(
        &self,
        task_id: &str,
        wt: crate::worktree::TaskWorktree,
        expected_worktree_version: i64,
        delete_branch: bool,
        reason: &'static str,
    ) {
        self.worktree_runtime_schedule_worktree_removal(
            task_id,
            wt,
            expected_worktree_version,
            delete_branch,
            reason,
        )
    }

    /// Arm durable schedules and move due occurrences into wake_fire.
    fn wake_external_events_schedule_rows(
        &self,
        now: i64,
        _budget: schedule_driver_contract::RecoveryBudget,
    ) -> usize {
        self.wake_external_events_runtime_schedule_rows(now, _budget)
    }

    async fn run_retention_maintenance_blocking(self: &Arc<Self>, now: i64) {
        // Retention can spend seconds scanning and writing SQLite even with a
        // row limit. Keep that work off the async workers serving phone reads.
        // The receipt prune waits until a recovery pass has finished, so the
        // first pass after start does not run it.
        let receipts = *self.first_recovery_pass.borrow();
        let runtime = Arc::clone(self);
        if let Err(error) = tokio::task::spawn_blocking(move || {
            runtime.run_retention_passes(now, receipts);
        })
        .await
        {
            eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: retention worker failed: {error}");
        }
    }

    async fn run_delivery_snapshot_retention(&self, now: i64) {
        if !self
            .aging_retention_config
            .lock()
            .expect("retention config poisoned")
            .enabled
        {
            return;
        }
        // Keep hydration pruning on the blocking pool so database access does not
        // block the async executor. Each tick handles one bounded batch.
        let store = self.store.clone();
        match tokio::task::spawn_blocking(move || {
            store.prune_delivery_snapshot_hydration(now, RETENTION_CHUNK)
        })
        .await
        {
            Ok(Ok(Some(count))) if count > 0 => eprintln!(
                "[{PREFRONTAL_MODULE_ID}] INFO: retention pass=delivery_snapshot_hydration aged={count}"
            ),
            Ok(Ok(_)) => {}
            Ok(Err(error)) => eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: delivery snapshot hydration retention failed: {error}"
            ),
            Err(error) => eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: delivery snapshot hydration retention task failed: {error}"
            ),
        }
    }

    /// Transitional composition-root shim for the consult-owned retention state.
    ///
    /// The ConsultCtx trait admits only the seven bounded retention operations;
    /// this method forwards the existing cadence argument without owning a lock.
    fn run_consult_retention_maintenance(&self, now: i64) {
        self.campaign.consult.run_retention_maintenance(self, now);
    }

    pub(crate) fn schedule_terminal_worktree_cache_purge(&self, task_id: &str) {
        self.worktree_runtime_schedule_terminal_worktree_cache_purge(task_id);
    }

    #[cfg(test)]
    pub(crate) async fn run_worktree_reclaim(&self, now: i64) -> WorktreeReclaimTickTelemetry {
        self.worktree_runtime_run_worktree_reclaim(now).await
    }

    /// Apply the user's `workers` settings. Silent-stall, unbound-launch and
    /// no-edit timers are fixed values now and keep their code defaults.
    pub(crate) fn apply_worker_settings(&self, params: &Value) {
        self.work.max_depth.store(
            params["max_depth"]
                .as_i64()
                .unwrap_or(crate::policy::DEFAULT_WORKER_NESTING),
            Ordering::Relaxed,
        );
    }

    /// Restore the saved module settings and the projects registry connection.
    pub fn rehydrate_module_config(&self) {
        self.rehydrate_non_registry_config();
        self.install_startup_projects_registry();
    }

    /// Rehydrate the last-pushed settings other than the projects registry.
    pub fn rehydrate_non_registry_config(&self) {
        match self.store.load_module_config("worktrees") {
            Ok(Some(raw)) => match serde_json::from_str::<Value>(&raw) {
                Ok(params) => match self.admit_worktrees_config(&params) {
                    Ok(cfg) => {
                        *self.core_ctx.worktrees.lock().expect("worktrees poisoned") = cfg;
                        eprintln!("[{PREFRONTAL_MODULE_ID}] rehydrated worktrees config from store");
                    }
                    // A row the op would refuse today stays out: defaults hold until
                    // a plugin instance pushes an admissible config.
                    Err(e) => eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] WARN: stored worktrees config refused, keeping defaults: {}",
                        e.message
                    ),
                },
                Err(e) => {
                    eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: stored worktrees config unparseable: {e}")
                }
            },
            Ok(None) => {}
            Err(e) => eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: worktrees config load failed: {e}"),
        }
        match self.store.load_module_config("module_config") {
            Ok(Some(raw)) => {
                match ModuleConfig::from_json(&raw) {
                    Ok(config) => {
                        *self
                            .shared_ctx
                            .configuration
                            .lock()
                            .expect("module config poisoned") = config;
                        eprintln!("[{PREFRONTAL_MODULE_ID}] rehydrated module config from store");
                    }
                    Err(error) => {
                        eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: stored module config unparseable: {error}")
                    }
                }
            }
            Ok(None) => {}
            Err(error) => {
                eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: module config load failed: {error}")
            }
        }
    }

    fn install_startup_projects_registry(&self) {
        // Freeze registry settings for the process lifetime: later config writes
        // cannot change the capability contract already declared in HELLO.
        let config = self
            .startup_projects_registry_config
            .get_or_init(|| {
                self.resolve_projects_registry_connection(ProjectsRegistryConfig::from_startup_env(
                    &self.core_ctx.connection_file,
                ))
            })
            .clone();
        let consumer = build_projects_consumer(&config, &self.core_ctx.project_root);
        let emitter =
            Arc::new(SessionLivenessEmitter::new().with_residence_store(Arc::clone(&self.store)));
        *self
            .projects_registry_config
            .lock()
            .expect("projects config poisoned") = config;
        self.core_ctx.projects_consumer.store(consumer);
        *self
            .session_liveness_emitter
            .lock()
            .expect("liveness emitter poisoned") = emitter;
    }

    /// Diagnostic seam (e2e): force a gate eval for a session NOW, bypassing the wall-
    /// clock maturity gate so the completion path is deterministically testable over the
    /// wire. `reason` defaults to Idle. Not part of the production cadence (that is
    /// controlled by `spawn_cadence`).
    async fn gate_eval_op(&self, params: Value) -> Result<Value, ManagerOpError> {
        self.work
            .task_lifecycle_gate_eval_op(self.work_context().ports, params)
            .await
    }

    /// Pin every task-targeted prompt, including producers that resolve recipient context
    /// independently and redrives of older recorded intents. Primary prompts stay untouched.
    pub(crate) fn apply_worker_prompt_context(
        &self,
        effect_type: &str,
        payload: &mut Value,
    ) -> Result<(), crate::effect_dispatch::DispatchError> {
        crate::effect_dispatch::require_notify_parent_envelopes(effect_type, payload)?;
        if effect_type == "notify_parent" {
            crate::delivery::refresh_terminal_failure_payload(self.store.as_ref(), payload)
                .map_err(crate::effect_dispatch::DispatchError::Store)?;
        }
        if effect_type == "prompt_session" {
            if let Some(session) = payload.get("target_session_id").and_then(Value::as_str) {
                if let Some(task) = self.store.get_task_by_session(session).map_err(|error| {
                    crate::effect_dispatch::DispatchError::Store(error.to_string())
                })? {
                    crate::worker_prompt::apply_task(payload, &task).map_err(|error| {
                        crate::effect_dispatch::DispatchError::Executor(error.to_string())
                    })?;
                }
            }
        }
        Ok(())
    }

    pub(crate) fn apply_recorded_worker_prompt_context(
        &self,
        intent: &mut EffectIntent,
    ) -> Result<(), crate::effect_dispatch::DispatchError> {
        if matches!(
            intent.effect_type.as_str(),
            "prompt_session" | "notify_parent"
        ) {
            let mut payload: Value =
                serde_json::from_str(&intent.payload_json).map_err(|error| {
                    crate::effect_dispatch::DispatchError::Executor(error.to_string())
                })?;
            self.apply_worker_prompt_context(&intent.effect_type, &mut payload)?;
            intent.payload_json = payload.to_string();
        }
        Ok(())
    }

    /// Dispatch a durable worker effect unless its target is paused.
    pub(crate) async fn dispatch_effect(
        &self,
        provider_id: &str,
        input: EffectDispatchInput,
    ) -> Result<DispatchOutcome, ManagerOpError> {
        if matches!(
            input.effect_type.as_str(),
            "prompt_session" | "create_session"
        ) && (input
            .task_id
            .as_deref()
            .is_some_and(|id| self.work.worker_is_paused(id))
            || input
                .target_session
                .as_deref()
                .is_some_and(|session| self.work.worker_session_is_paused(session)))
        {
            return Err(ManagerOpError {
                code: "task_paused",
                message: "The owner paused this worker; only work resume may continue it".into(),
            });
        }
        self.dispatch_effect_explicit(provider_id, input).await
    }

    async fn dispatch_effect_explicit(
        &self,
        provider_id: &str,
        mut input: EffectDispatchInput,
    ) -> Result<DispatchOutcome, ManagerOpError> {
        self.apply_worker_prompt_context(&input.effect_type, &mut input.payload)
            .map_err(|error| ManagerOpError::store(error.to_string()))?;
        if is_substrate_owner(provider_id).is_some() {
            return self.dispatch_substrate_effect(input).await;
        }
        Err(ManagerOpError {
            code: "plugin_host_removed",
            message: format!("Plugin host provider {provider_id} is no longer supported"),
        })
    }

    /// Stores a terminal run's accumulated usage with the worker's existing durable run state.
    pub(crate) async fn record_llm_runner_substrate_usage(
        &self,
        session_id: &str,
        run_id: Option<&str>,
        usage: BrocaUsage,
    ) {
        self.work
            .llm_runner_consumer_runtime_record_substrate_usage(session_id, run_id, usage)
            .await
    }

    async fn dispatch_substrate_effect(
        &self,
        input: EffectDispatchInput,
    ) -> Result<DispatchOutcome, ManagerOpError> {
        self.work
            .llm_runner_consumer_runtime_dispatch_substrate_effect(input)
            .await
    }

    fn resolve_role_material_for_dispatch(
        &self,
        role: &str,
        workload: &str,
        provider: &str,
        model_id: &str,
        variant: Option<&str>,
        tools: &[&str],
        project_root: &Path,
        correlation: &str,
        iq: u8,
        eq: u8,
    ) -> Result<crate::persona::role::RoleMaterial, ManagerOpError> {
        self.resolve_role_material_for_dispatch_with_submit_tool(
            role,
            workload,
            provider,
            model_id,
            variant,
            tools,
            project_root,
            correlation,
            iq,
            eq,
            false,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn resolve_role_material_for_dispatch_with_submit_tool(
        &self,
        role: &str,
        workload: &str,
        provider: &str,
        model_id: &str,
        variant: Option<&str>,
        tools: &[&str],
        project_root: &Path,
        correlation: &str,
        iq: u8,
        eq: u8,
        submit_tool: bool,
    ) -> Result<crate::persona::role::RoleMaterial, ManagerOpError> {
        // These calls run directly on the module's LLM runner, not through the
        // configurable worker router. Their internal workload labels
        // (`sidekick.map`, `sidekick.wake`, `campaign.plan`) are not worker
        // workload classes, so the harness is stated here instead of routed: a
        // router lookup would warn about an unknown class on every call and
        // answer OpenCode.
        let direct_llm_runner_role = matches!(
            role,
            "sidekick.reader"
                | "sidekick.reviewer"
                | "sidekick.map"
                | "sidekick.explore"
                | "wake.author"
                | "athena.panel_member"
                | "athena.synthesizer"
        );
        let mut context = crate::persona::context::dispatch_context(
            crate::persona::context::DispatchContextInputs {
                role,
                workload,
                provider: Some(provider),
                model_id: Some(model_id),
                variant,
                model_family: None,
                tools,
                mcp: &[],
                project_id: None,
                workspace_id: None,
                iq,
                eq,
                harness_override: direct_llm_runner_role
                    .then_some(prefrontal_core::manager::substrate::WorkerSubstrate::Broca),
                substrate_project_id: None,
            },
        );
        if role == "athena.panel_member" {
            context["harness"]["capabilities"]["submit_tool"] = json!(submit_tool);
        }
        let harness = context["harness"]["id"].as_str().unwrap_or("opencode");
        let tool_catalog = if harness == "opencode" {
            self.require_live_tool_catalog(harness)?
        } else {
            tool_provider::executor_tool_catalog(tools)
        };
        let params = serde_json::json!({
            "context_version": crate::persona::context::v2::PERSONA_CONTEXT_V2,
            "kind": "role",
            "target": role,
            "context": context,
            "correlation": { "invocation_id": correlation },
        });
        let actor = crate::persona::wire::AuthenticatedActor {
            session_id: "role-dispatch".to_string(),
        };
        let reconciler = self.flows.require_flow_reconciler()?;
        let response = if let Some(campaign_id) = correlation.strip_prefix("campaign:") {
            crate::persona::ops::campaign_role_material(
                &actor,
                &params,
                &self.store,
                project_root,
                &tool_catalog,
                campaign_id,
                None,
                Some(self.persona.campaign_pin_resumer()),
            )
            .unwrap_or_else(|error| error.envelope())
        } else if let Some(call_id) = correlation.strip_prefix("call:") {
            crate::persona::ops::call_role_material(
                &actor,
                &params,
                &self.store,
                project_root,
                &tool_catalog,
                call_id,
                reconciler,
            )
            .unwrap_or_else(|error| error.envelope())
        } else {
            crate::persona::ops::dispatch_with_reconciler(
                crate::persona::wire::OP_MATERIAL,
                params,
                Some(actor),
                &self.store,
                Some(project_root),
                Some(&tool_catalog),
                None,
                reconciler,
                self.persona.campaign_pin_resumer(),
                None,
            )
        };
        crate::persona::role::material_from_dispatch_response(role, &response).map_err(|message| {
            ManagerOpError {
                code: "persona_role_unresolved",
                message,
            }
        })
    }

    /// The wake-author lane: one prose ask in, one validated wake plan out.
    /// The lane AUTHORS only: it reads the caller's existing wake rows so the
    /// plan can reuse instead of duplicate, and it returns the plan for the
    /// caller to inspect and commit with `wake.create`. It never registers,
    /// never holds credentials, and never executes anything. An invalid reply
    /// is retried once with a correction notice; after the second invalid
    /// reply the op fails with a typed error rather than a default plan,
    /// which would commit wakes nobody asked for.
    async fn author_wake_plan(
        &self,
        prose: &str,
        params: &Value,
    ) -> Result<(WakePlan, WakeCaller), ManagerOpError> {
        let prose = prose.trim();
        if prose.is_empty() {
            return Err(ManagerOpError::invalid(
                "wake author requires non-empty prose",
            ));
        }
        // The wire skeleton stamps these from the transport bind identity
        // before dispatch (and removes any caller-supplied copy), so they are
        // the caller's identity, not params.
        let stamp = wake_ops::CallerStamp {
            harness: params
                .get("callerHarness")
                .and_then(Value::as_str)
                .map(str::to_string),
            session: params
                .get("callerSession")
                .and_then(Value::as_str)
                .map(str::to_string),
        };
        let caller = wake_ops::classify_caller(&self.store, &stamp);
        let (author_kind, author_identity, schedule_filter, policy_filter) = match &caller {
            // Primary sessions see every row: they may author at any scope,
            // so reuse has to consider all of them.
            WakeCaller::Primary { session } => (
                wake_author::WakeAuthorKind::Primary,
                session.clone(),
                WakeScheduleFilter::default(),
                WakePolicyFilter::default(),
            ),
            // Agents see only their own scope's rows: the inventory doubles
            // as the reuse source and the privacy boundary.
            WakeCaller::Agent { agent_id } => (
                wake_author::WakeAuthorKind::Agent,
                agent_id.clone(),
                WakeScheduleFilter {
                    scope_kind: Some(WakeScopeKind::Agent),
                    scope_key: Some(agent_id.clone()),
                    created_by_kind: None,
                },
                WakePolicyFilter {
                    scope_kind: Some(WakeScopeKind::Agent),
                    scope_key: Some(agent_id.clone()),
                    source_kind: None,
                    source_key: None,
                },
            ),
            WakeCaller::Unauthenticated => {
                return Err(ManagerOpError {
                    code: "unauthorized",
                    message: "wake.author: caller identity is required".to_string(),
                });
            }
        };
        let schedules = self
            .store
            .list_wake_schedules(&schedule_filter)
            .map_err(ManagerOpError::store)?;
        let policies = self
            .store
            .list_wake_policies(&policy_filter)
            .map_err(ManagerOpError::store)?;
        let inventory = wake_author::format_inventory(&schedules, &policies);
        let mut author = wake_author::author_section(author_kind, &author_identity);
        let caller_directory = params
            .get("callerDirectory")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty());
        let caller_project_id = params
            .get("callerProjectID")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty());
        let attribution_project = stamp
            .harness
            .as_deref()
            .zip(stamp.session.as_deref())
            .and_then(|(harness, session)| {
                self.store
                    .find_live_agent_id_by_residence_session(harness, session)
                    .ok()
                    .flatten()
            })
            .and_then(|agent| self.store.get_agent_row(&agent).ok().flatten()?.project_id);
        if caller_directory.is_some() || caller_project_id.is_some() {
            author.push_str("\nCALLER CONTEXT");
            if let Some(directory) = caller_directory {
                author.push_str(&format!("\nProject root: {directory}"));
            }
            if let Some(project_id) = caller_project_id {
                author.push_str(&format!(
                    "\nCurrent project id: {project_id}. Primary requests about this project should use project:{project_id}; agent policy scope remains omitted and is stamped to agent:<self>."
                ));
            }
        }

        // Route like the sidekick classifier: explore class, iq 30, on Broca.
        let role_project_root = caller_directory
            .map(Path::new)
            .unwrap_or(&self.core_ctx.project_root);
        let mut route_input =
            core_oneshot_route_input(prefrontal_core::module_name!(".wake"), None, Vec::new());
        route_input.project_root = Some(role_project_root.to_string_lossy().into_owned());
        let selected = match self
            .core_ctx
            .route_cooldown_recorder
            .select_route_waiting(
                route_input,
                tokio::time::Instant::now() + Duration::from_secs(120),
            )
            .await
        {
            Ok(result) => result,
            Err(error) => {
                eprintln!("[{PREFRONTAL_MODULE_ID}] wake.author route selection failed: {error}");
                if crate::routing_wait::wait_cap_error(&error) {
                    return Err(ManagerOpError::executor(error));
                }
                return Err(ManagerOpError {
                    code: "wake_author_failed",
                    message: "wake.author: no model route available".to_string(),
                });
            }
        };
        let decision_id = selected.decision_id.clone();
        let Some((provider, model_name, variant)) = selected_route_model(&selected.selected) else {
            // No route is a typed failure, never a silent default plan.
            return Err(ManagerOpError {
                code: "wake_author_failed",
                message: "wake.author: no model route available".to_string(),
            });
        };

        static CALL_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        let call_id = format!(
            "call_wake_author_{}",
            CALL_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        );
        let _call_pin = crate::sidekick::task_role_pin::CallPinGuard::new(call_id.clone());
        let material = self.resolve_role_material_for_dispatch(
            "wake.author",
            "sidekick.wake",
            &provider,
            &model_name,
            variant.as_deref(),
            &[],
            role_project_root,
            &format!("call:{call_id}"),
            30,
            0,
        )?;
        let outcome = wake_author::author_with_role_material_retries(
            &material,
            prose,
            &inventory,
            &author,
            |prompt| async {
                let mut params = wake_author::wake_author_oneshot_params(
                    prompt,
                    &provider,
                    &model_name,
                    variant.as_deref(),
                );
                params.service_tier_chosen = selected
                    .selected
                    .prompt_params
                    .get("service_tier_chosen")
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                params.runner = selected.selected.broca_runner().ok();
                match self
                    .llm_oneshot_for_decision(
                        params,
                        std::future::pending::<()>(),
                        &decision_id,
                        attribution_project.as_deref(),
                    )
                    .await
                {
                    LlmOneshotOutcome::Emit(value) => {
                        match value.get("text").and_then(Value::as_str) {
                            Some(text) => Ok(text.to_string()),
                            None => {
                                let error = value.get("error").map(|error| {
                                    let code = error
                                        .get("code")
                                        .and_then(Value::as_str)
                                        .unwrap_or("unknown_error");
                                    let message = error
                                        .get("message")
                                        .and_then(Value::as_str)
                                        .unwrap_or("no message");
                                    format!("{code}: {message}")
                                });
                                Err(error.unwrap_or_else(|| {
                                    "llm.oneshot returned no wake-author text".to_string()
                                }))
                            }
                        }
                    }
                    LlmOneshotOutcome::Cancelled => {
                        Err("llm.oneshot wake author was cancelled".to_string())
                    }
                }
            },
        )
        .await;

        let (route_outcome, last_error) = match &outcome {
            Ok(_) => (RouteOutcome::Completed, None),
            Err(error) => (
                crate::llm_runner_consumer::oneshot_failure_route_outcome(error.last_issue()),
                Some(error.to_string()),
            ),
        };
        if let Err(error) = if self
            .store
            .routing_report_is_registered(&decision_id)
            .unwrap_or(false)
        {
            Ok(())
        } else {
            self.core_ctx
                .route_cooldown_recorder
                .set_decision_outcome(&decision_id, route_outcome, last_error)
                .await
        } {
            eprintln!("[{PREFRONTAL_MODULE_ID}] wake.author outcome report failed for {decision_id}: {error}");
        }

        match outcome {
            Ok(plan) => Ok((plan, caller)),
            Err(error) => Err(ManagerOpError {
                code: "wake_author_failed",
                message: error.to_string(),
            }),
        }
    }

    async fn dispatch_recorded_substrate_intent(&self, intent: &EffectIntent) {
        let now = now_ms();
        let backoff = ReconcileBackoff::default();
        self.reconcile_substrate_intent(intent, now, &backoff).await;
    }

    fn materialize_spec_supersession_correction(
        &self,
        intent: &EffectIntent,
    ) -> Result<EffectIntent, String> {
        let mut materialized = intent.clone();
        let Ok(mut payload) = serde_json::from_str::<Value>(&intent.payload_json) else {
            return Ok(materialized);
        };
        let Some(correction) = payload.get(SPEC_SUPERSESSION_CORRECTION_KEY) else {
            return Ok(materialized);
        };
        let Some(source_id) = correction.get("source_id").and_then(Value::as_str) else {
            return Ok(materialized);
        };
        let successor_id = correction.get("successor_id").and_then(Value::as_str);
        let successor = match successor_id {
            Some(successor_id) => match self
                .store
                .get_campaign(successor_id)
                .map_err(|error| format!("successor campaign read failed: {error}"))?
            {
                Some(campaign) => {
                    let reason = self
                        .store
                        .get_consult(successor_id)
                        .map_err(|error| format!("successor consult read failed: {error}"))?
                        .and_then(|consult| consult.terminal_reason);
                    Some((successor_id, campaign.phase, reason))
                }
                None => None,
            },
            None => None,
        };
        let text = render_spec_supersession_correction(
            source_id,
            successor
                .as_ref()
                .map(|(id, phase, reason)| (*id, *phase, reason.as_deref())),
        );
        payload["parts"] = json!([{ "type": "text", "text": system_reminder(&text) }]);
        materialized.payload_json = payload.to_string();
        Ok(materialized)
    }

    async fn dispatch_recorded_intent_by_owner(&self, intent: &EffectIntent) {
        let mut intent = intent.clone();
        if !self.recheck_due_ask_reminder(&mut intent, now_ms(), &ReconcileBackoff::default()) {
            return;
        }
        let intent = &intent;
        if let Some(source_id) = spec_resume_reminder_source(intent) {
            match self.store.spec_resume_reminder_source_is_parked(&source_id) {
                Ok(true) => {}
                Ok(false) => {
                    let _ = self.store.retire_spec_resume_reminder_if_stale(
                        &intent.effect_id,
                        &source_id,
                        now_ms(),
                    );
                    return;
                }
                // A stale action is unsafe to emit when source authority cannot be read.
                Err(_) => return,
            }
        }
        let materialized = match self.materialize_spec_supersession_correction(intent) {
            Ok(materialized) => materialized,
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] supersession correction read failed for {}: {error}; deferring delivery",
                    intent.effect_id
                );
                return;
            }
        };
        if prefrontal_core::effects::intent_routes_through_pi_plugin(
            &materialized.owner_provider,
            materialized.transport.as_deref(),
        ) {
            return;
        }
        if is_substrate_owner(&materialized.owner_provider).is_some() {
            self.dispatch_recorded_substrate_intent(&materialized).await;
            return;
        }
    }

    #[cfg(test)]
    async fn record_broca_error_cooldown(
        &self,
        attempt: &LlmAttemptRecord,
        error: &Value,
        now: i64,
    ) -> bool {
        self.campaign
            .llm_runner_consumer_runtime_record_broca_error_cooldown(
                self.campaign_ports(),
                attempt,
                error,
                now,
            )
            .await
    }

    /// Start the FOUR cadence loops: a FAST candidacy tick, a SLOW status sweep, an
    /// independent DRAINS loop (stall ladder / circuit breaker / parent renudge: off the sweep so a
    /// slow provider poll cannot delay them), and a RECOVERY loop (reconcile / completing-recovery /
    /// settled-create / slot+candidacy reconcilers / orphan reaper / prune / ping: off the sweep so
    /// a parked sweep cannot starve recovery). Each is an unref'd tokio task so they do not hold the
    /// process alive past shutdown. Returns the join handles (dropped on exit; best-effort).
    /// Every pass runs through `run_cadence_pass` (the recovery loop through its supervisor), so a
    /// panic in one pass is logged and counted under its name and the loop keeps its schedule.
    pub fn spawn_cadence(
        self: &Arc<Self>,
    ) -> (
        tokio::task::JoinHandle<()>,
        tokio::task::JoinHandle<()>,
        tokio::task::JoinHandle<()>,
        tokio::task::JoinHandle<()>,
    ) {
        if let Err(error) = self.ensure_local_machine_binding() {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] local registry machine binding unavailable: {}",
                error.message
            );
        }
        let fast_rt = Arc::clone(self);
        let fast = tokio::spawn(async move {
            let mut tick = tokio::time::interval(std::time::Duration::from_millis(FAST_TICK_MS));
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tick.tick().await;
                let _ = fast_rt
                    .run_cadence_pass("candidacy_tick", fast_rt.run_candidacy_tick())
                    .await;
                // Promote any queued tasks whose model now has a free slot. Decoupled
                // from release (a self-healing pass): also recovers tasks left queued by a
                // restart, and a missed promote on one release is caught next tick.
                let _ = fast_rt
                    .run_cadence_pass(
                        "promote_queued",
                        fast_rt.work.promote_queued(fast_rt.owned_work_ports()),
                    )
                    .await;
            }
        });
        let slow_rt = Arc::clone(self);
        // SLOW STATUS SWEEP: poll every tracked session's host status + the read-only-traffic
        // epoch hygiene ping. This is the loop that can PARK on a slow/unreachable provider (each
        // poll is bounded by CALL_TIMEOUT, but a fleet of slow polls makes the whole sweep slow),
        // so it carries ONLY the status reads: NOT recovery (moved to its own cadence below).
        let slow = tokio::spawn(async move {
            // Run events wake worker status reads between sweeps; dropping this
            // task's JoinSet stops that loop with the sweep.
            let mut children = tokio::task::JoinSet::new();
            let reports = Arc::clone(&slow_rt);
            children.spawn(async move {
                let mut tick = tokio::time::interval(std::time::Duration::from_secs(60));
                tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    tick.tick().await;
                    reports
                        .run_cadence_pass("routing_report_delivery", async {
                            if let Err(error) = crate::routing_report::recovery_sweep(
                                &reports.store,
                                &reports.core_ctx.route_cooldown_recorder,
                                now_ms(),
                            )
                            .await
                            {
                                eprintln!(
                                    "[{PREFRONTAL_MODULE_ID}] WARN: route.report recovery sweep: {error}"
                                );
                            }
                        })
                        .await;
                }
            });
            let wake_rt = Arc::clone(&slow_rt);
            children.spawn(async move { wake_rt.serve_broca_run_event_wakes().await });
            let inbox_rt = Arc::clone(&slow_rt);
            children.spawn(async move { inbox_rt.serve_runner_head_inbox_wakes().await });
            let queue_rt = Arc::clone(&slow_rt);
            children.spawn(async move {
                let mut tick = tokio::time::interval(Duration::from_secs(60));
                tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    tick.tick().await;
                    queue_rt
                        .run_cadence_pass(
                            "queued_launch_sweep",
                            queue_rt
                                .work
                                .sweep_queued_launches(queue_rt.owned_work_ports()),
                        )
                        .await;
                }
            });
            let mut tick = tokio::time::interval(std::time::Duration::from_millis(SLOW_SWEEP_MS));
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tick.tick().await;
                slow_rt
                    .run_cadence_pass(
                        "persona_catalog_refresh",
                        slow_rt.refresh_persona_module_catalog(),
                    )
                    .await;
                let _ = slow_rt
                    .run_cadence_pass("status_sweep", slow_rt.run_status_sweep())
                    .await;
            }
        });
        let recovery = self.spawn_recovery_cadence();
        // INDEPENDENT drains cadence: the safety nets run on their own timer so a slow
        // status sweep (a poll parked on an unreachable provider) can never delay a stall
        // terminalize / breaker drain / parent renudge by minutes.
        let drains_rt = Arc::clone(self);
        let drains = tokio::spawn(async move {
            let mut tick = tokio::time::interval(std::time::Duration::from_millis(SLOW_SWEEP_MS));
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            // Keep late-result pulls off the drains' network waits. Dropping
            // this task's JoinSet also stops the poller during shutdown.
            let mut children = tokio::task::JoinSet::new();
            let generic_late_relay = Arc::clone(&drains_rt.core_ctx.head_tools);
            let late_ledger = Arc::clone(&drains_rt.cadence_panics);
            let event_cadence = Arc::clone(&drains_rt.event_cadence);
            children.spawn(async move {
                let mut tick = tokio::time::interval(std::time::Duration::from_secs(5));
                tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    tick.tick().await;
                    let poll =
                        generic_late_relay.poll_late_results_with_cadence(Some(&event_cadence));
                    if let Some(Err(error)) =
                        late_ledger.run_pass("late_result_poll", poll, now_ms).await
                    {
                        eprintln!("[head-tools] late-result poll: {error}");
                    }
                }
            });
            loop {
                tick.tick().await;
                drains_rt
                    .run_cadence_pass("drains", drains_rt.run_drains())
                    .await;
                // Expiry is local even while basal or the event bus is down;
                // piggyback notices must not depend on receiving its event.
                let expire = async { drains_rt.store.flow_template_expire(now_ms()) };
                if let Some(Err(error)) = drains_rt
                    .run_cadence_pass("flow_template_expiry", expire)
                    .await
                {
                    crate::log_throttle::throttled!(warn, "flow_template.expiry", error.to_string(); %error, "flow.template.expiry_retry");
                }
            }
        });
        (fast, slow, recovery, drains)
    }

    /// Test-only: whether the Broca run-event wake batch about to run should panic, consuming
    /// one armed panic. Only the single wake loop calls this, so the load and the decrement
    /// cannot race.
    #[cfg(test)]
    pub(crate) fn take_injected_run_event_batch_panic(&self) -> bool {
        let armed = &self.recovery_cadence_probe.panicking_run_event_batches;
        if armed.load(Ordering::SeqCst) == 0 {
            return false;
        }
        armed.fetch_sub(1, Ordering::SeqCst);
        true
    }

    /// Run one pass of a periodic background loop, catching a panic inside it. The panic is
    /// logged and counted under `pass` (health reports it while the pass keeps panicking) and
    /// yields `None`, so the calling loop keeps its schedule; a normal finish yields the output.
    pub async fn run_cadence_pass<Fut: Future>(
        &self,
        pass: &'static str,
        run: Fut,
    ) -> Option<Fut::Output> {
        self.cadence_panics
            .run_pass(
                pass,
                prefrontal_core::write_ledger::store_labelled(pass, run),
                now_ms,
            )
            .await
    }

    /// Spawn a loop that calls `run` every `period` (missed ticks are skipped, the first tick is
    /// immediate), each call as a `run_cadence_pass` named `pass`. The call itself happens inside
    /// the caught pass, so a panic while building the future is caught too.
    pub fn spawn_supervised_cadence<F, Fut>(
        &self,
        pass: &'static str,
        period: std::time::Duration,
        mut run: F,
    ) -> tokio::task::JoinHandle<()>
    where
        F: FnMut() -> Fut + Send + 'static,
        Fut: Future<Output = ()> + Send,
    {
        let ledger = Arc::clone(&self.cadence_panics);
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(period);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tick.tick().await;
                ledger
                    .run_pass(
                        pass,
                        prefrontal_core::write_ledger::store_labelled(pass, async { run().await }),
                        now_ms,
                    )
                    .await;
            }
        })
    }

    /// The recovery cadence period: SLOW_SWEEP_MS in production, shortened by tests.
    fn recovery_cadence(&self) -> std::time::Duration {
        #[cfg(test)]
        {
            let override_ms = self
                .recovery_cadence_probe
                .cadence_ms
                .load(Ordering::SeqCst);
            if override_ms > 0 {
                return std::time::Duration::from_millis(override_ms);
            }
        }
        std::time::Duration::from_millis(SLOW_SWEEP_MS)
    }

    /// Resolves once the recovery loop has finished its first full pass after
    /// start. Work that start-up does not need waits on this.
    pub async fn first_recovery_pass_done(&self) {
        let mut done = self.first_recovery_pass.subscribe();
        // The sender lives as long as this runtime, so the wait cannot fail.
        let _ = done.wait_for(|done| *done).await;
    }

    /// INDEPENDENT RECOVERY cadence: the reconcile + recovery passes MUST NOT sit behind the
    /// status sweep's await-all (a fleet of slow polls would delay completing-recovery / create-
    /// reconcile / slot+candidacy reconciliation by minutes: a liveness regression). On their
    /// own timer they fire every cadence period regardless of how long a sweep parks. Product
    /// owners are only launched from here (each on its own task), never awaited, and a watchdog
    /// task reports any loop phase that runs past one cadence period while it is still running.
    ///
    /// The returned task supervises the loop: a panic anywhere in a pass ends only that loop
    /// task, so the supervisor records it under `recovery_loop` (with the phase it died in),
    /// waits one cadence period, and starts the loop again. A pass that panics every time is
    /// therefore retried once per period and shows a climbing consecutive count in health,
    /// rather than ending recovery for the life of the process. Aborting the returned task
    /// also stops the loop it runs.
    fn spawn_recovery_cadence(self: &Arc<Self>) -> tokio::task::JoinHandle<()> {
        let cadence = self.recovery_cadence();
        let shared = RecoveryLoopShared::default();
        let watchdog_phase = Arc::clone(&shared.phase_watch);
        let watchdog_runtime = Arc::downgrade(self);
        tokio::spawn(async move {
            let check_every = (cadence / 6).max(std::time::Duration::from_millis(10));
            // Stops with the runtime, so it never outlives the loop it watches.
            while watchdog_runtime.strong_count() > 0 {
                tokio::time::sleep(check_every).await;
                if let Some(line) = watchdog_phase.overrun_report(Instant::now(), cadence) {
                    eprintln!("{line}");
                }
            }
        });
        let supervisor_rt = Arc::clone(self);
        tokio::spawn(async move {
            loop {
                let mut running =
                    AbortOnDrop(supervisor_rt.spawn_recovery_loop(cadence, shared.clone()));
                match (&mut running.0).await {
                    Err(error) if error.is_panic() => {
                        let phase = shared.phase_watch.current_name();
                        shared.phase_watch.idle();
                        let message = format!(
                            "phase {}: {}",
                            phase.unwrap_or("between phases"),
                            schedule_driver_contract::panic_payload_message(
                                error.into_panic().as_ref()
                            )
                        );
                        supervisor_rt.cadence_panics.record_panic(
                            RECOVERY_LOOP_PASS,
                            &message,
                            now_ms(),
                        );
                        // Restart after one period, so a pass that panics every time runs at
                        // the cadence instead of in a tight restart loop.
                        tokio::time::sleep(cadence).await;
                    }
                    // The loop never ends on its own; a cancelled loop means shutdown.
                    _ => return,
                }
            }
        })
    }

    /// One run of the recovery loop, from its first full pass until it panics or is aborted.
    /// `shared` carries what must outlive a restart (see `RecoveryLoopShared`).
    fn spawn_recovery_loop(
        self: &Arc<Self>,
        cadence: std::time::Duration,
        shared: RecoveryLoopShared,
    ) -> tokio::task::JoinHandle<()> {
        let recovery_rt = Arc::clone(self);
        let RecoveryLoopShared {
            entorhinal_session_sync_in_flight,
            entorhinal_session_sync_due,
            project_revalidation_in_flight,
            consent_in_flight,
            project_revalidation,
            phase_watch,
            worktree_maintenance,
        } = shared;
        let run = async move {
            let mut cadence_deadline = tokio::time::Instant::now();
            let mut last_owner_wake_log: Option<tokio::time::Instant> = None;
            loop {
                phase_watch.idle();
                let cadence_sleep =
                    cadence_deadline.saturating_duration_since(tokio::time::Instant::now());
                let sleep_plan = recovery_sleep_plan(
                    cadence_sleep,
                    recovery_rt.next_product_recovery_sleep_ms(now_ms()),
                );
                tokio::time::sleep(sleep_plan.delay).await;
                crate::sidekick::task_role_pin::reap_abandoned_call_pins(now_ms());
                let woke_at = tokio::time::Instant::now();
                if !recovery_wake_runs_full_cadence(sleep_plan, woke_at >= cadence_deadline) {
                    let product_recovery_invocations =
                        recovery_rt.launch_due_product_recovery_drivers();
                    // Owner wakes can fire every 250ms while a domain keeps asking for
                    // an immediate retry; a line per wake would be a log storm. Log only
                    // wakes that started an owner, and at most once per cadence period.
                    // Owner durations are reported by the full pass's summary line.
                    if product_recovery_invocations > 0
                        && last_owner_wake_log
                            .map_or(true, |at| woke_at.duration_since(at) >= cadence)
                    {
                        last_owner_wake_log = Some(woke_at);
                        eprintln!(
                            "[{PREFRONTAL_MODULE_ID}] recovery-owner-wake product_recovery_invocations={product_recovery_invocations}"
                        );
                    }
                    continue;
                }
                loop {
                    cadence_deadline += cadence;
                    if cadence_deadline > woke_at {
                        break;
                    }
                }
                let mut recovery_telemetry = RecoveryIterationTelemetry::begin();
                // One clock for the whole pass: the suspect probe dates and ages suspicions on it,
                // so how long the phases before it run cannot shift a probe by a cadence.
                let pass_started_ms = now_ms();
                let phase_started = phase_watch.enter("store_snapshot");
                // ORDER: completion/create recovery + slot reclamation run BEFORE the bounded
                // reconcile. run_reconcile_tick still awaits every due row before later recovery
                // phases, and a down provider can occupy up to two overlapping host-call rounds
                // (the established per-provider cap). If it ran first it would delay completion
                // recovery and SLOT RELEASE. These recovery passes are local store ops (no host
                // await on the common path), so running them first keeps slot/completion latency
                // bounded.
                // Refresh the health snapshot FIRST: health.check answers from this memory copy
                // (never live store reads: see domain_health), so it must be at most one recovery
                // tick stale even when the passes below park on slow providers.
                // Mark memory's write history BEFORE the store read: reconcile keeps memory's
                // copy of any task written after the mark, since its store row may be older.
                let write_mark = recovery_rt.work.working_set.write_mark();
                let recovery_tasks = recovery_rt
                    .work
                    .non_terminal_tasks_off_runtime("recovery.store_snapshot")
                    .await
                    .ok();
                let mut detection = recovery_rt.work.working_set.begin_detection();
                if let Some(tasks) = recovery_tasks.as_deref() {
                    recovery_rt
                        .work
                        .working_set
                        .reconcile(write_mark, tasks, &mut detection);
                    let _ = recovery_rt
                        .work
                        .working_set
                        .cross_check_one(&mut detection, |task_id| {
                            recovery_rt.store.get_task(task_id)
                        });
                }
                recovery_rt.refresh_health_store_snapshot_from(now_ms(), recovery_tasks.as_deref());
                recovery_telemetry.record(
                    "store_snapshot",
                    phase_started,
                    recovery_tasks.as_ref().map_or(0, Vec::len),
                );
                phase_watch.idle();
                // Check the diagnostic's own deadline before launching any git work.
                // Requests still read only its last completed snapshot.
                if recovery_rt
                    .work
                    .unshipped_settled_work
                    .refresh_due(Instant::now())
                {
                    schedule_driver_contract::claim_and_spawn_single_flight(
                        "unshipped_settled_work",
                        &recovery_rt.unshipped_settled_work_in_flight,
                        {
                            let state = Arc::clone(&recovery_rt.work.unshipped_settled_work);
                            let store = Arc::clone(&recovery_rt.store);
                            let config = Arc::clone(&recovery_rt.core_ctx.core_config);
                            move || async move {
                                let result = tokio::task::spawn_blocking(move || {
                                    state.refresh(&store, pass_started_ms, &config)
                                })
                                .await;
                                match result {
                                    Ok(Ok(())) => {}
                                    result => eprintln!(
                                        "[{PREFRONTAL_MODULE_ID}] WARN: unshipped settled work diagnostics: {result:?}"
                                    ),
                                }
                            }
                        },
                    );
                }
                // Dedicated delivery and residence-flip ledgers record which registry operations
                // were accepted, so recovery need not guess acceptance from current host state.
                let phase_started = phase_watch.enter("registry");
                let registry_recovered = recovery_rt.run_agent_registry_recovery().await;
                recovery_telemetry.record("registry", phase_started, registry_recovered);
                phase_watch.idle();
                recovery_rt
                    .recover_idle_masons(pass_started_ms, recovery_tasks.as_deref())
                    .await;
                let phase_started = phase_watch.enter("task_recovery");
                // Completing-recovery: re-drive `completing` rows whose finalizer crashed/lost the
                // race to terminal.
                if let Some(tasks) = recovery_tasks.as_deref() {
                    let _ = recovery_rt
                        .work
                        .run_completing_recovery_inner(
                            recovery_rt.owned_work_ports(),
                            false,
                            Some(tasks),
                        )
                        .await;
                }
                recovery_rt.launch_completion_recovery(recovery_tasks.as_deref());
                // Unless the previous one is still running, start a probe of Masons whose
                // first send has not confirmed its plan (send.status, then at most one resend
                // under the same send id), so most confirm or fail by name well inside the
                // five-minute plan deadline the sweep above enforces. A launch send.status
                // cannot answer for is left to that deadline.
                if let Some(probe_guard) = recovery_rt.work_context().work.claim_first_send_probe()
                {
                    let probe_rt = Arc::clone(&recovery_rt);
                    tokio::spawn(prefrontal_core::write_ledger::store_labelled(
                        "worker_liveness.first_send_probe",
                        async move {
                            let _probe_guard = probe_guard;
                            probe_rt
                                .work
                                .worker_liveness_probe_unconfirmed_first_sends(
                                    probe_rt.work_context().ports,
                                    now_ms(),
                                )
                                .await;
                        },
                    ));
                }
                // Settled-create recovery: adopt/terminalize a `starting`/no-session task whose
                // create intent already settled (a bind-strand the reconcile loop won't re-drive).
                if let Some(tasks) = recovery_tasks.as_deref() {
                    let _ = recovery_rt
                        .work
                        .run_settled_create_recovery_from(recovery_rt.owned_work_ports(), tasks)
                        .await;
                    let _ = recovery_rt
                        .work
                        .run_unbound_launch_timeout_from(
                            recovery_rt.owned_work_ports(),
                            tasks,
                            now_ms(),
                        )
                        .await;
                }
                let reconciled = recovery_rt
                    .work
                    .run_stranded_work_execution_reconciliation(&recovery_rt.work_context())
                    .await;
                if reconciled > 0 {
                    eprintln!("[{PREFRONTAL_MODULE_ID}] reconciled {reconciled} stranded work execution(s)");
                }
                // Earlier executions a retry replaced while they were parked; each one
                // retired is logged by the pass.
                let _ = recovery_rt
                    .work
                    .run_replaced_execution_retirement(recovery_rt.owned_work_context(), None)
                    .await;
                // Slot reconciler: free any in-memory slot guard whose task is durably terminal.
                let _ = recovery_rt
                    .work
                    .reconcile_terminal_slots(recovery_rt.work_context().ports);
                // Spawn pin reconciler: drop persona spawn pins of sessions whose task is
                // durably retired but whose release was missed (a dropped terminal path).
                let _ = recovery_rt.work.reconcile_retired_spawn_pins();
                // Re-derive probe membership from store truth. Candidacy is only the activity and
                // gate-state overlay; a dead worker cannot emit the event that would recreate it.
                if let Some(tasks) = recovery_tasks.as_deref() {
                    let _ = recovery_rt.work.seed_liveness_probe_population_from(
                        recovery_rt.work_context().ports,
                        tasks,
                        now_ms(),
                    );
                }
                // Pending reconciler: re-queue any durably-pending task absent from the in-memory
                // queued index (a panicked/dropped promote_queued spawn removed it from queued
                // before start_task ran → it would otherwise strand pending until restart).
                if let Some(tasks) = recovery_tasks.as_deref() {
                    let _ = recovery_rt.work.reconcile_orphaned_pending_from(tasks);
                }
                // Session-deleted cascade redrive: a tombstone left by a cascade that returned
                // `false` during LIVE processing (a transient child-list/terminalize store error)
                // is otherwise only redriven at boot, so a detached child of a deleted parent would
                // strand until restart. Redriving on the recovery cadence re-runs the idempotent
                // cascade and clears the tombstone on durable success, within one tick.
                let _ = recovery_rt.drain_session_deleted_tombstones().await;
                // Parent-terminal child-cascade redrive: a crash after the parent terminal CAS
                // can drop the process-local cancel spawn. The durable row is redriven here.
                let _ = recovery_rt.drain_terminal_child_cascades().await;
                recovery_telemetry.record(
                    "task_recovery",
                    phase_started,
                    recovery_tasks.as_ref().map_or(0, Vec::len),
                );
                phase_watch.idle();
                let phase_started = phase_watch.enter("intent_preflight");
                let exhausted_terminalized = match recovery_rt
                    .store
                    .terminalize_exhausted_not_sent_intents(
                        ReconcileBackoff::default().max_attempts,
                        now_ms(),
                    ) {
                    Ok(effect_ids) => {
                        let count = effect_ids.len();
                        for effect_id in effect_ids {
                            eprintln!(
                                "[alfonso-core] reap: not-sent intent {effect_id} terminalized (reconcile_exhausted)"
                            );
                        }
                        count
                    }
                    Err(error) => {
                        eprintln!(
                            "[alfonso-core] WARN: exhausted not-sent intent reap failed: {error}"
                        );
                        0
                    }
                };
                recovery_telemetry.record(
                    "intent_preflight",
                    phase_started,
                    exhausted_terminalized,
                );
                phase_watch.idle();
                let phase_started = phase_watch.enter("runner_session_release");
                // Releasing finished runner sessions waits on the runner, so it runs on its
                // own single-flight task and is never awaited here.
                recovery_rt.launch_runner_session_release_pass();
                recovery_telemetry.record("runner_session_release", phase_started, 0);
                phase_watch.idle();
                let phase_started = phase_watch.enter("entorhinal_session_sync");
                // Ends Entorhinal bindings of workers core can never revive and
                // runs the one-time runner backfill. Its calls wait on
                // Entorhinal, so it runs on its own single-flight task at most
                // once a minute and is never awaited here.
                let sync_now = now_ms();
                if entorhinal_session_sync_due.load(Ordering::Acquire) <= sync_now {
                    entorhinal_session_sync_due.store(
                        sync_now.saturating_add(ENTORHINAL_SESSION_SYNC_INTERVAL_MS),
                        Ordering::Release,
                    );
                    schedule_driver_contract::claim_and_spawn_single_flight(
                        "entorhinal_session_sync",
                        &entorhinal_session_sync_in_flight,
                        {
                            let rt = Arc::clone(&recovery_rt);
                            move || async move {
                                let advertised =
                                    crate::entorhinal_sessions::LifecycleGate::shared()
                                        .advertised(
                                            &rt.core_ctx.connection_file,
                                            &rt.core_ctx.catalog_consumer,
                                        )
                                        .await;
                                let service = rt.session_service();
                                let report = crate::entorhinal_session_sync::run_pass(
                                    &rt.store,
                                    &service,
                                    advertised,
                                    now_ms(),
                                    crate::entorhinal_session_sync::PASS_LIMIT,
                                )
                                .await;
                                if report != Default::default() {
                                    eprintln!("[{PREFRONTAL_MODULE_ID}] entorhinal session sync: {report:?}");
                                }
                            }
                        },
                    );
                }
                recovery_telemetry.record("entorhinal_session_sync", phase_started, 0);
                phase_watch.idle();
                let phase_started = phase_watch.enter("project_id_revalidation");
                // Re-checks provisional project ids against the projects registry. Its
                // requests can wait on a slow registry, so it runs on its own single-flight
                // task with a bounded batch and is never awaited here.
                schedule_driver_contract::claim_and_spawn_single_flight(
                    "project_id_revalidation",
                    &project_revalidation_in_flight,
                    {
                        let rt = Arc::clone(&recovery_rt);
                        let revalidation = Arc::clone(&project_revalidation);
                        move || async move {
                            let consumer = rt.projects_consumer();
                            revalidation.run_pass(&rt.store, consumer.as_ref()).await;
                        }
                    },
                );
                recovery_telemetry.record("project_id_revalidation", phase_started, 0);
                phase_watch.idle();
                // Consent transport cannot hold up local task recovery. The owner
                // serializes intake and outcome polling; new raises are not registered.
                if recovery_rt
                    .event_cadence
                    .poll_due("consent", Duration::from_secs(10 * 60))
                {
                    schedule_driver_contract::claim_and_spawn_single_flight(
                        "consent_recovery",
                        &consent_in_flight,
                        {
                            let rt = Arc::clone(&recovery_rt);
                            move || async move {
                                rt.run_consent_recovery(now_ms()).await;
                            }
                        },
                    );
                }
                let phase_started = phase_watch.enter("orphaned_terminal_intent_settlement");
                // Zombie reap: `terminal` status with NULL settled_at is a contradiction (a
                // settled outcome that never stamped its settle time); such rows accrue
                // reconcile attempts forever and are never prune-eligible. Close it BEFORE the
                // bounded reconcile so no reconcile pass ever touches those rows again.
                let orphaned_terminal_intents_settled = match recovery_rt
                    .store
                    .settle_orphaned_terminal_intents(now_ms())
                {
                    Ok(effect_ids) => {
                        let count = effect_ids.len();
                        for effect_id in effect_ids {
                            eprintln!(
                                    "[alfonso-core] reap: terminal intent {effect_id} stamped settled (terminal_without_settled_at)"
                                );
                        }
                        count
                    }
                    Err(error) => {
                        eprintln!(
                            "[alfonso-core] WARN: terminal-without-settled reap failed: {error}"
                        );
                        0
                    }
                };
                recovery_telemetry.record(
                    "orphaned_terminal_intent_settlement",
                    phase_started,
                    orphaned_terminal_intents_settled,
                );
                phase_watch.idle();
                let phase_started = phase_watch.enter("effect_reconciliation");
                // Bounded reconcile (resolve outcome_unknown effects so they never strand). Runs
                // AFTER the local recovery + slot reclamation above (which are store-only and must
                // not wait behind reconcile's host redrives) but BEFORE the reaper (which itself
                // does host aborts). Independent providers overlap; same-provider work is capped
                // at two in flight.
                let effects_reconciled = recovery_rt.run_reconcile_tick().await;
                recovery_telemetry.record(
                    "effect_reconciliation",
                    phase_started,
                    effects_reconciled,
                );
                phase_watch.idle();
                let phase_started = phase_watch.enter("terminal_create_orphan_reap");
                // Orphan reaper: abort the landed session of a completed-create whose task
                // terminalized UNBOUND. MUST run before the prune below (which removes the completed
                // create intent of a terminal task). Returns whether EVERY abort was durably
                // recorded; if not, SKIP the prune this tick so the create-intent evidence survives
                // for the next reaper pass (else a failed-abort + successful-prune would delete the
                // only record of the landed session → an unrecoverable orphan runner).
                let reaped_clean = recovery_rt
                    .work
                    .reap_terminal_unbound_create_orphans()
                    .await;
                // Recover late positive receipts before historical rows can be pruned.
                // GC settled intents older than the retention window so the effect_intent table
                // stays bounded (an unsettled row is never pruned: still needs reconcile).
                let settled_intents_pruned = if reaped_clean {
                    recovery_rt
                        .store
                        .prune_settled_intents(now_ms() - SETTLED_INTENT_RETENTION_MS)
                        .unwrap_or(0)
                } else {
                    0
                };
                recovery_telemetry.record(
                    "terminal_create_orphan_reap",
                    phase_started,
                    settled_intents_pruned,
                );
                phase_watch.idle();
                let phase_started = phase_watch.enter("room_deadline_recovery");
                #[cfg(test)]
                {
                    let probe = &recovery_rt.recovery_cadence_probe;
                    // Only this loop decrements, so the load and the decrement cannot race.
                    if probe.panicking_passes.load(Ordering::SeqCst) > 0 {
                        probe.panicking_passes.fetch_sub(1, Ordering::SeqCst);
                        panic!("injected recovery pass panic");
                    }
                }
                // Room transitions stay ahead of consult provider I/O.
                recovery_rt.run_rooms_deadline_sweep(now_ms()).await;
                recovery_telemetry.record("room_deadline_recovery", phase_started, 0);
                phase_watch.idle();
                // Start the product drivers still on the residual cadence. Gather
                // evidence and the subscription hub own no scheduled recovery pass, so neither has
                // a ceremonial entry. Each due owner starts on its own task and this pass does not
                // wait for any of them: an owner stuck on slow I/O delays only its own next run,
                // never the health snapshot or reconciliation of the next pass. Each owner's
                // figure below is its longest run (and total rows) among the runs that finished
                // since the previous summary line.
                phase_watch.enter("product_recovery_launch");
                let product_recovery_invocations =
                    recovery_rt.launch_due_product_recovery_drivers();
                let mut completed_owner_runs: Vec<(&'static str, u64, usize)> = Vec::new();
                for (telemetry_name, duration_ms, recovered) in
                    recovery_rt.take_completed_product_recovery_runs()
                {
                    match completed_owner_runs
                        .iter_mut()
                        .find(|(name, _, _)| *name == telemetry_name)
                    {
                        Some((_, longest_ms, rows)) => {
                            *longest_ms = (*longest_ms).max(duration_ms);
                            *rows = rows.saturating_add(recovered);
                        }
                        None => completed_owner_runs.push((telemetry_name, duration_ms, recovered)),
                    }
                }
                for (telemetry_name, duration_ms, recovered) in completed_owner_runs {
                    recovery_telemetry.record_millis(telemetry_name, duration_ms, recovered);
                }
                recovery_telemetry.record(
                    "product_recovery_invocations",
                    Instant::now(),
                    product_recovery_invocations,
                );
                phase_watch.idle();
                let maintenance_now = now_ms();
                recovery_rt
                    .run_recovery_worktree_maintenance(
                        maintenance_now,
                        &worktree_maintenance,
                        &phase_watch,
                        &mut recovery_telemetry,
                    )
                    .await;
                let phase_started = phase_watch.enter("deferred_maintenance");
                recovery_rt
                    .run_retention_maintenance_blocking(maintenance_now)
                    .await;
                recovery_rt
                    .run_delivery_snapshot_retention(maintenance_now)
                    .await;
                // Accepted-but-unreplied ticker: WARN (with the METHOD name) for every data
                // request still unreplied past the threshold. Re-warns each tick WHILE the
                // request is in flight: a permanently wedged handler never completes,
                // and naming its method is what makes silent client-side timeouts diagnosable.
                let _ = recovery_rt
                    .request_liveness
                    .warn_overdue(REQUEST_UNREPLIED_WARN_MS);
                recovery_telemetry.record("deferred_maintenance", phase_started, 0);
                phase_watch.idle();
                let phase_started = phase_watch.enter("delivery_backfill");
                // Delivery backfill is a timeout-heavy host lane and does not participate in the
                // residual ordering edges (completion/slot before reconciliation, reconciliation
                // orphan reaping before intent pruning). Drive it on its own
                // due-aware single-flight task so it cannot stall this timer.
                // After RecoveryPassResult::complete(), skip relaunch until a completion re-arms
                // its own task (re-checked alone) or DELIVERY_BACKFILL_BACKSTOP_MS elapses (the
                // whole window). The backstop exists because a result written by a crashed pass
                // before the re-arm would otherwise wait forever. The first tick after boot is eager.
                let launched = recovery_rt.spawn_completed_delivery_backfill_if_due(now_ms());
                recovery_telemetry.record(
                    "delivery_backfill",
                    phase_started,
                    usize::from(launched),
                );
                phase_watch.idle();
                let iteration_ms = recovery_telemetry.elapsed_ms();
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] recovery-loop summary {}",
                    recovery_telemetry.summary_line()
                );
                let cadence_ms = cadence.as_millis().min(u128::from(u64::MAX)) as u64;
                if iteration_ms > cadence_ms.saturating_mul(2) {
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] WARN: recovery-loop iteration exceeded 2x cadence elapsed={}ms cadence={}ms",
                        iteration_ms, cadence_ms
                    );
                }
                recovery_rt
                    .cadence_panics
                    .record_completed(RECOVERY_LOOP_PASS);
                recovery_rt.first_recovery_pass.send_replace(true);
                #[cfg(test)]
                recovery_rt
                    .recovery_cadence_probe
                    .recovery_pass_finished
                    .notify_one();
            }
        };
        tokio::spawn(prefrontal_core::write_ledger::store_labelled(
            RECOVERY_LOOP_PASS,
            run,
        ))
    }

    /// Re-drive any `completing` row whose finalizer never reached terminal (a crash between
    /// the running→completing CAS and the terminal CAS, or a snapshot-write failure that left
    /// the row completing). Idempotent + race-free by construction (NOT by a timing threshold):
    /// the snapshot is write-once, the terminal CAS has exactly one winner, and the intent
    /// inserts re-arm a retired row but never duplicate (ON CONFLICT DO UPDATE), so even if the
    /// original (slow-but-alive) finalizer and this recovery both run, the result is written once
    /// and the intents inserted once. NOTE on result-text recency: unlike run_completion_path
    /// (which prefers the gate transcript over a lagging fresh read), recovery writes whatever its
    /// own fresh read returns: bounded by COMPLETING_RECOVERY_GRACE_MS (60s), within which a
    /// slow-but-alive finalizer is expected to win the snapshot first (result-text quality only;
    /// lifecycle is unaffected). Runs on boot + the slow cadence. Returns the number recovered.
    pub async fn run_completing_recovery(self: &Arc<Self>) -> usize {
        self.work
            .task_lifecycle_run_completing_recovery(self.owned_work_ports())
            .await
    }

    /// Boot variant: no live finalizer exists, so skip the cadence grace window and recover
    /// stranded `completing` rows immediately.
    pub async fn run_completing_recovery_on_boot(self: &Arc<Self>) -> usize {
        self.work
            .task_lifecycle_run_completing_recovery_on_boot(self.owned_work_ports())
            .await
    }

    /// BOOT redrive of the session.deleted cascade outbox: re-run handle_session_deleted for every
    /// tombstone that outlived the last run (a crash between recording the tombstone and the
    /// cascade finishing). handle_session_deleted is idempotent (every child terminalize is a
    /// CAS), so re-running a partially-applied cascade is safe; clear the tombstone after. This is
    /// the durability backstop that keeps a `detached` child of a deleted parent from stranding.
    pub async fn drain_session_deleted_tombstones(self: &Arc<Self>) -> usize {
        self.work
            .task_lifecycle_drain_session_deleted_tombstones(self.owned_work_ports())
            .await
    }

    /// BOOT/cadence redrive of the parent-terminal child-cascade outbox.
    pub async fn drain_terminal_child_cascades(self: &Arc<Self>) -> usize {
        self.work
            .task_lifecycle_drain_terminal_child_cascades(self.owned_work_ports())
            .await
    }

    /// Re-check a due ask reminder's asks before it is redriven. Returns false when the
    /// reminder must not go out on this pass: every ask it names is resolved (it was retired),
    /// or the asks could not be read (it is retried after a backoff). A reminder that still
    /// names a pending ask is narrowed to those asks in `intent` and in the store.
    pub(crate) fn recheck_due_ask_reminder(
        &self,
        intent: &mut EffectIntent,
        now: i64,
        backoff: &ReconcileBackoff,
    ) -> bool {
        if !intent.payload_json.contains("ask_reminder") {
            return true;
        }
        let Ok(payload) = serde_json::from_str::<Value>(&intent.payload_json) else {
            return true;
        };
        match crate::ask_reminder::recheck_ask_reminder(
            self.store.as_ref(),
            &intent.effect_id,
            &payload,
            now,
        ) {
            Ok(crate::ask_reminder::AskReminderRecheck::NotAReminder) => true,
            Ok(crate::ask_reminder::AskReminderRecheck::OwnerPaused) => false,
            Ok(crate::ask_reminder::AskReminderRecheck::Pending(checked)) => {
                if let Err(error) = self.repair_consult_reminder_owner(intent, &checked, now) {
                    eprintln!(
                        "[ask] reminder {} route could not be repaired: {error}",
                        intent.effect_id
                    );
                    let _ = self.store.bump_reconcile(
                        &intent.effect_id,
                        now + backoff.delay_ms(intent.reconcile_attempts),
                    );
                    return false;
                }
                if checked != payload {
                    intent.payload_json = checked.to_string();
                }
                true
            }
            Ok(crate::ask_reminder::AskReminderRecheck::Retired) => false,
            Err(error) => {
                eprintln!(
                    "[ask] reminder {} asks could not be re-checked: {error}; retrying later",
                    intent.effect_id
                );
                let _ = self.store.bump_reconcile(
                    &intent.effect_id,
                    now + backoff.delay_ms(intent.reconcile_attempts),
                );
                false
            }
        }
    }

    /// Older slice-local reminders were sometimes assigned to a sibling's
    /// worker substrate. The ask's consult retains the actual caller route;
    /// repair only when that caller is the reminder's exact target session.
    fn repair_consult_reminder_owner(
        &self,
        intent: &mut EffectIntent,
        payload: &Value,
        now: i64,
    ) -> Result<(), String> {
        if is_substrate_owner(&intent.owner_provider).is_none() {
            return Ok(());
        }
        let Some(markers) = payload["ask_reminder"]["asks"].as_array() else {
            return Ok(());
        };
        for marker in markers {
            let Some(id) = marker["ask_id"].as_str() else {
                continue;
            };
            let Some(ask) =
                AskStore::get(self.store.as_ref(), id).map_err(|error| error.to_string())?
            else {
                continue;
            };
            if !is_consult_owned_clarification_ask(&ask) {
                continue;
            }
            let Some(consult) = self
                .store
                .get_consult(&ask.asker_session_id)
                .map_err(|error| error.to_string())?
            else {
                continue;
            };
            if consult.caller_session != intent.target_session
                || consult.caller_provider_id.is_empty()
            {
                continue;
            }
            if consult.caller_provider_id == intent.owner_provider {
                return Ok(());
            }
            if !self
                .store
                .rehome_intent_owner(
                    &intent.effect_id,
                    &intent.owner_provider,
                    &consult.caller_provider_id,
                    now,
                )
                .map_err(|error| error.to_string())?
            {
                return Err("reminder owner changed during repair".into());
            }
            intent.owner_provider = consult.caller_provider_id;
            intent.intent_epoch = 0;
            return Ok(());
        }
        Ok(())
    }

    fn retire_removed_pi_plugin_intent(&self, intent: &EffectIntent, now: i64) -> bool {
        if !prefrontal_core::effects::intent_routes_through_pi_plugin(
            &intent.owner_provider,
            intent.transport.as_deref(),
        ) {
            return false;
        }
        // The Pi plugin was removed, so no provider can deliver these intents.
        if let Err(error) = self
            .store
            .retire_intent_for_deleted_target(&intent.effect_id, now)
        {
            tracing::warn!(effect_id = %intent.effect_id, %error, "could not retire intent for removed Pi plugin");
        }
        true
    }

    /// Process one bounded page of due `sent_pending`/`outcome_unknown` intents.
    /// Route and owner checks stay serial; ready rows run under a per-provider cap.
    pub(crate) async fn run_reconcile_tick(self: &Arc<Self>) -> usize {
        self.core_ctx
            .subscription_hub
            .prune_terminal_send_evidence()
            .await;
        #[cfg(test)]
        self.recovery_cadence_probe
            .reconcile_ticks
            .fetch_add(1, Ordering::SeqCst);
        let now = now_ms();
        // Settle open intents whose task has already finished before listing the due ones.
        // A reminder recorded after its worker went terminal is never sent (the substrate
        // reconcile path holds finalization reminders to a finished worker), so without this
        // it would stay open for good and keep delivery-backlog health degraded. This tick
        // runs once at startup and then on the slow-sweep cadence, so rows left by an earlier
        // process clear on the next boot.
        if let Err(error) = self.store.settle_moot_intents_for_terminal_tasks(
            now.saturating_sub(MOOT_TERMINAL_TASK_INTENT_GRACE_MS),
            now,
        ) {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] settling intents of finished tasks failed: {error}"
            );
        }
        let due: Vec<EffectIntent> = match self
            .store
            .list_intents_due_for_reconcile(now, RECONCILE_PASS_LIMIT)
        {
            Ok(d) => d,
            Err(_) => return 0,
        };
        let backoff = ReconcileBackoff::default();
        let mut processed = 0;
        let mut ready = Vec::new();
        for mut intent in due {
            if intent.effect_type == worker_scope_kill::EFFECT {
                ready.push((intent.owner_provider.clone(), intent));
                continue;
            }
            if self.retire_removed_pi_plugin_intent(&intent, now) {
                processed += 1;
                continue;
            }
            // A pause holds its worker's sends, but a held prompt the run record shows
            // delivered settles now rather than staying unknown until the resume.
            if let Some(settled) = self.work.settle_or_hold_paused_intent(&intent, now) {
                processed += settled;
                continue;
            }
            // An ask reminder whose asks were all answered meanwhile is retired here rather
            // than redriven, and one that still names a pending ask is narrowed to those asks
            // (see `crate::ask_reminder`).
            if !self.recheck_due_ask_reminder(&mut intent, now, &backoff) {
                processed += 1;
                continue;
            }
            // A completion wake is obsolete once its managed target has terminalized. Check before
            // opening a provider channel, then check again under the per-parent delivery lock below
            // to close a terminalization race while the channel is being acquired.
            match self.work.terminal_parent_notify_decision(&intent) {
                NotifyDeliveryDecision::Deliver => {}
                NotifyDeliveryDecision::Suppressed => {
                    processed += 1;
                    continue;
                }
                NotifyDeliveryDecision::Deferred => {
                    let _ = self.store.bump_reconcile(
                        &intent.effect_id,
                        now + backoff.delay_ms(intent.reconcile_attempts),
                    );
                    processed += 1;
                    continue;
                }
            }
            if matches!(
                intent.effect_type.as_str(),
                "route_reselect" | "quota_model_move"
            ) {
                ready.push((intent.owner_provider.clone(), intent));
                continue;
            }
            match self.prepare_reconcile_intent_owner(&mut intent, now) {
                ReconcileOwnerPreparation::Ready => {}
                ReconcileOwnerPreparation::LostRace => {
                    processed += 1;
                    continue;
                }
            }
            if self.retire_removed_pi_plugin_intent(&intent, now) {
                processed += 1;
                continue;
            }
            ready.push((intent.owner_provider.clone(), intent));
        }
        if ready.is_empty() {
            return processed;
        }
        let runtime = Arc::clone(self);
        let row_results = schedule_driver_contract::run_bounded_per_provider_work(
            ready,
            schedule_driver_contract::DEFAULT_DEAD_HOST_PROBES_PER_PROVIDER,
            move |intent| {
                let runtime = Arc::clone(&runtime);
                async move {
                    runtime
                        .reconcile_one_ready_intent(intent, now, backoff)
                        .await
                }
            },
        )
        .await;
        processed + row_results.into_iter().sum::<usize>()
    }

    /// Reconcile one due intent that already passed fair selection, terminal-parent
    /// suppression/deferral, and owner preparation. Host waits live here so the
    /// per-provider scheduler can overlap independent rows. Returns 1 when the row
    /// consumed a pass slot, or 0 when a lost CAS / store error left it for later.
    async fn reconcile_one_ready_intent(
        self: &Arc<Self>,
        mut intent: EffectIntent,
        now: i64,
        backoff: ReconcileBackoff,
    ) -> usize {
        if intent.effect_type == worker_scope_kill::EFFECT {
            if let Err(error) = self.drive_scope_kill(&intent.effect_id, now).await {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] scope stop {} deferred: {}",
                    intent.effect_id, error.message
                );
            }
            if let Some(task_id) = intent.task_id.as_deref() {
                if let Err(error) = self.finish_scope_kill_recovery(task_id) {
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] scope stop cleanup {task_id} deferred: {}",
                        error.message
                    );
                }
            }
            return 1;
        }
        if self.work.pause_blocks_intent(&intent) {
            return 0;
        }
        if intent.effect_type == "quota_model_move" {
            self.work
                .drive_quota_model_move(self.owned_work_ports(), &intent, now)
                .await;
            return 1;
        }
        #[cfg(test)]
        self.await_reconcile_tick_hold(&intent.owner_provider).await;
        if self
            .apply_recorded_worker_prompt_context(&mut intent)
            .is_err()
        {
            return 0;
        }
        if intent.effect_type == "route_reselect" {
            self.work
                .redrive_launch_route_selection(self.work_context().ports, &intent, now)
                .await;
            return 1;
        }
        // Broca owns its worker sends, not a host channel. Queued answers need
        // its executor to confirm the user transcript before they can settle.
        if is_substrate_owner(&intent.owner_provider) == Some(WorkerSubstrate::Broca) {
            self.reconcile_substrate_intent(&intent, now, &backoff)
                .await;
            return 1;
        }
        0
    }

    /// Park this ready row until the test releases the hold. Subscribe before
    /// counting the entry so a release cannot be missed, then re-check the flag
    /// in case the release won the race.
    #[cfg(test)]
    async fn await_reconcile_tick_hold(&self, provider_id: &str) {
        let hold = &self.reconcile_tick_hold;
        if !hold.enabled.load(Ordering::SeqCst) {
            return;
        }
        let notified = hold.release.notified();
        tokio::pin!(notified);
        let _ = notified.as_mut().enable();
        {
            let mut by_provider = hold
                .entered_by_provider
                .lock()
                .expect("reconcile tick hold poisoned");
            *by_provider.entry(provider_id.to_string()).or_insert(0) += 1;
        }
        hold.entered.fetch_add(1, Ordering::SeqCst);
        if !hold.released.load(Ordering::SeqCst) {
            notified.await;
        }
    }

    /// The owner for a notice reporting an undelivered wake to `target`. The notice goes to the
    /// same session as the wake, so it normally keeps the wake's owner. A worker substrate owner
    /// (Broca, Pi worker) can only deliver into its own worker sessions, though: when the target
    /// is not one of them it is the worker's parent, and repeating the substrate owner would
    /// strand the notice exactly like the wake it reports on. That case is re-owned by the host
    /// serving the parent session: a live Pi head registration, else the task's recorded parent
    /// host, else a live provider on the task's parent directory. With no better answer the
    /// wake's owner is kept.
    pub(crate) fn undelivered_notice_owner(
        &self,
        wake: &EffectIntent,
        target: &str,
        _now: i64,
    ) -> Result<String, ManagerOpError> {
        let recorded = wake.owner_provider.clone();
        if is_substrate_owner(&recorded).is_none() {
            return Ok(recorded);
        }
        match self.store.get_task_by_session(target) {
            Ok(Some(task)) if task.owner_provider_id.as_deref() == Some(recorded.as_str()) => {
                return Ok(recorded);
            }
            Ok(_) => {}
            Err(_) => return Ok(recorded),
        }
        let Some(task) = wake
            .task_id
            .as_deref()
            .and_then(|task_id| self.store.get_task(task_id).ok().flatten())
            .filter(|task| task.parent_session_id.as_deref() == Some(target))
            .or_else(|| {
                // Grouped reminders have no task_id. A sibling's parent route
                // still names this exact head; its worker owner does not.
                self.store
                    .live_task_projections_by_parent(target)
                    .ok()?
                    .into_iter()
                    .find(|task| {
                        parent_wake_provider_for_task(task)
                            .is_some_and(|owner| is_substrate_owner(&owner).is_none())
                    })
            })
        else {
            return Ok(recorded);
        };
        if let Some(parent) = task
            .parent_provider_id
            .as_deref()
            .filter(|id| !id.is_empty() && is_substrate_owner(id).is_none())
        {
            return Ok(parent.to_string());
        }
        Ok(recorded)
    }

    /// Rehydrate in-flight tasks after a module restart. Rebuild candidacy and
    /// slot counts from the durable store. Returns (reattached, requeued).
    ///
    /// Disposition by persisted state:
    ///   - running/detached_running WITH a session → REATTACH: force-acquire its slot (it
    ///     is in-flight regardless of the current limit), seed candidacy as Active; the
    ///     slow sweep then polls the real host status (idle→gate→complete, absent→crash).
    ///   - pending/queued WITHOUT a session → REQUEUE: the promote pass starts it FIFO.
    ///   - starting / completing (mid-flight at crash) → REQUEUE/REATTACH by best signal;
    ///     the reconcile + gate loops re-drive them (create-reconcile by title resolves a
    ///     lost-ack create; a re-run completion is idempotent via effect dedup).
    pub fn rehydrate_on_boot(&self) -> Result<(usize, usize), ManagerOpError> {
        self.recover_sidekick_items_on_boot()?;
        self.recover_inbox_on_boot();
        self.inbox.start_awaited_work_module_watch();
        match crate::wake_external_events::backfill_peer_full_render_reads(
            self.store.as_ref(),
            now_ms(),
        ) {
            Ok(0) => {}
            Ok(recorded) => eprintln!(
                "[wake] marked {recorded} fully delivered peer message(s) read from completed deliveries"
            ),
            Err(error) => eprintln!("[wake] peer full-render backfill failed: {error}"),
        }
        self.task_lifecycle_rehydrate_on_boot()
    }

    /// Inbox startup recovery: overdue do-not-disturb expiries commit, then attempts left
    /// `claimed` or `ready` are abandoned and their items re-pend. Delivery
    /// passes retry failed recovery before doing any inbox work.
    pub fn recover_inbox_on_boot(&self) -> bool {
        self.ensure_inbox_recovered(false)
    }

    fn ensure_inbox_recovered(&self, from_runner_wake: bool) -> bool {
        if self.inbox.is_recovered() {
            return true;
        }
        prefrontal_core::write_ledger::with_store_label("inbox.legacy_adoption", || {
            self.inbox
                .recover_on_boot(from_runner_wake, || self.adopt_legacy_inbox_notices())
        })
    }

    /// The inbox's reading of target activity: the session-activity tracker.
    fn inbox_observer(&self) -> crate::inbox::scheduler::SessionActivityObserver {
        crate::inbox::scheduler::SessionActivityObserver::new(Arc::clone(
            &self.core_ctx.session_activity,
        ))
    }

    /// One inbox scheduler pass. Heads on OpenCode and Pi are delivered
    /// through the host-effect path; after the pass the head adapter
    /// dispatches what reached `sending` and applies every open head attempt's
    /// intent status. Broca workers are delivered through the llm-runner
    /// consumer: a running worker by steer, a resumable one without a running
    /// turn by a follow-up run.
    pub async fn run_inbox_scheduler_pass(self: &Arc<Self>) -> usize {
        self.run_inbox_scheduler_pass_checked().await.0
    }

    async fn run_inbox_scheduler_pass_checked(self: &Arc<Self>) -> (usize, Option<i64>, bool) {
        use crate::inbox::{runner_head::RunnerHeadAdapter, scheduler::TargetKind};
        use prefrontal_core::write_ledger::{
            current_store_label, store_labelled, with_store_label,
        };
        let parent_label = current_store_label().unwrap_or_else(|| "inbox_scheduler".into());
        let subphase = |step: &str| format!("{parent_label}:{step}");
        if !self.recover_inbox_on_boot() {
            return (0, None, true);
        }
        let mut failed = false;
        let mut next_due = None;
        // Connect to Broca only when a worker has inbox work, so a core with no
        // Broca does not pay a connect attempt every pass.
        let worker_work = self.inbox.prepare_worker_work(now_ms());
        failed |= worker_work.is_err();
        let worker_work = worker_work.unwrap_or(false);
        let mut worker_ready = false;
        if worker_work {
            let placements = self.store.inbox_worker_placements().unwrap_or_else(|_| {
                failed = true;
                Vec::new()
            });
            for placement in placements {
                let ready = self
                    .prepare_inbox_worker(&placement, subphase("worker_prepare"))
                    .await;
                worker_ready |= ready;
                failed |= !ready;
            }
        }
        let broca = self.inbox.inbox_broca_adapter();
        let observer: Arc<dyn crate::inbox::scheduler::InboxObserver> =
            broca.observer(Arc::new(self.inbox_observer()));
        // Heads moved onto an llm-runner are delivered to through that runner.
        let runner_sender: Arc<dyn crate::inbox::runner_head::RunnerHeadSender> = Arc::new(
            crate::runner_head_runtime::RuntimeRunnerHeadSender(Arc::clone(self)),
        );
        #[cfg(test)]
        let runner_sender = self
            .test_head_sender
            .lock()
            .unwrap()
            .clone()
            .map(|sender| sender as Arc<dyn crate::inbox::runner_head::RunnerHeadSender>)
            .unwrap_or(runner_sender);
        let runner_head_queues = Arc::new(
            RunnerHeadAdapter::new(Arc::clone(&self.store), runner_sender)
                .with_recovery_cutoff(self.inbox.recovery_cutoff_ms())
                .with_queue_state(self.inbox.runner_queue_state())
                .with_head_catalog(self.catalog_policy.clone()),
        );
        let (due, checked) = self.check_catalog_holds(&runner_head_queues).await;
        next_due = next_due.into_iter().chain(due).min();
        failed |= !checked;
        let recovered = runner_head_queues.recover_unreturned(now_ms()).await;
        if let Err(error) = &recovered {
            failed = true;
            tracing::warn!(%error, "checking sends left by the previous process failed; the next pass retries");
        }
        if let Err(error) = runner_head_queues.reconcile_queued(now_ms()).await {
            failed = true;
            tracing::warn!(%error, "runner head queued notices could not be reconciled");
        }
        match runner_head_queues.next_action_after_recovery(now_ms(), recovered.ok().flatten()) {
            Ok(at) => next_due = next_due.into_iter().chain(at).min(),
            Err(_) => failed = true,
        }
        let runner_heads: Arc<dyn crate::inbox::scheduler::InboxAdapter> = runner_head_queues;
        let releases = crate::inbox::release::ReleaseDriver::new(
            Arc::clone(&self.store),
            Arc::clone(&observer),
            Arc::new(crate::inbox::family_a::CoreTemplates::new(Arc::clone(
                &self.store,
            ))),
            Arc::new(crate::inbox::release::WakePolicyQuietHours::new(
                Arc::clone(&self.store),
            )),
        )
        .with_adapter(
            crate::inbox::runner_head::RUNNER_HEAD_ADAPTER,
            Arc::clone(&runner_heads),
        )
        .with_head_catalog(self.catalog_policy.clone());
        let scheduler = crate::inbox::scheduler::InboxScheduler::new(
            Arc::clone(&self.store),
            observer,
            Arc::new(crate::inbox::family_a::CoreTemplates::new(Arc::clone(
                &self.store,
            ))),
            Arc::new(crate::inbox::family_f::OperationalReadiness::new(
                Arc::clone(&self.store),
                Arc::clone(&self.core_ctx.session_activity),
            )),
        )
        .with_adapter(
            TargetKind::Head,
            crate::inbox::runner_head::RUNNER_HEAD_ADAPTER,
            runner_heads,
        )
        .with_adapter(
            TargetKind::Worker,
            crate::inbox::broca::BROCA_ADAPTER,
            Arc::clone(&broca) as Arc<dyn crate::inbox::scheduler::InboxAdapter>,
        )
        .with_head_catalog(self.catalog_policy.clone());
        // Adopted legacy notices follow their intent, which the effect path
        // still owns, until it settles.
        let adopted = match self.store.inbox_reconcile_adopted_group_a(now_ms()) {
            Ok(changed) => changed,
            Err(error) => {
                failed = true;
                eprintln!("[inbox] adopted notice settlement failed: {error}");
                0
            }
        } + match self.store.inbox_reconcile_adopted_group_d(now_ms()) {
            Ok(changed) => changed,
            Err(error) => {
                failed = true;
                eprintln!("[inbox] adopted room notice settlement failed: {error}");
                0
            }
        } + match self.store.inbox_reconcile_adopted_group_e(now_ms()) {
            Ok(changed) => changed,
            Err(error) => {
                failed = true;
                eprintln!("[inbox] adopted group (e) notice settlement failed: {error}");
                0
            }
        };
        let scheduler = Arc::new(scheduler);
        let (scheduled, pass_deadline, due, schedule_failed) = crate::inbox_account_gate::run_pass(
            &self.store,
            self.inbox.activity_recovery(),
            &self.core_ctx.session_activity,
            &RuntimeHeadActivityReader(Arc::clone(self)),
            &scheduler,
            Arc::new(releases),
            &subphase,
        )
        .await;
        let mut rows = adopted + scheduled;
        failed |= schedule_failed;
        next_due = next_due.into_iter().chain(due).min();
        // Without a connection no follow-up is launched: a launch whose request
        // cannot be built counts as failed and records a cutoff, after which the
        // same items cannot start a run until a newer item or a later timer comes due.
        if worker_work && worker_ready {
            let wire = self.inbox.broca_wire();
            let launcher = crate::inbox::follow_up::FollowUpLauncher::new(
                Arc::clone(&self.store),
                wire,
                Arc::clone(&broca),
                Arc::new(crate::inbox::family_a::CoreTemplates::new(Arc::clone(
                    &self.store,
                ))),
                Arc::new(crate::inbox::family_f::OperationalReadiness::new(
                    Arc::clone(&self.store),
                    Arc::clone(&self.core_ctx.session_activity),
                )),
            );
            match with_store_label(subphase("follow_up"), || launcher.run_pass(now_ms())) {
                Ok(report) => rows += report.claimed + report.launched,
                Err(error) => {
                    failed = true;
                    eprintln!("[inbox] follow-up launch pass failed: {error}");
                }
            }
        }
        match store_labelled(subphase("worker_receipts"), broca.tick(now_ms())).await {
            Ok(report) => rows += report.sent + report.polled,
            Err(error) => {
                failed = true;
                eprintln!("[inbox] Broca adapter tick failed: {error}");
            }
        }
        let (next_due, clock_failed) =
            self.inbox_pass_clocks(&scheduler, &broca, pass_deadline, next_due, subphase);
        failed |= clock_failed;
        (rows, next_due, failed)
    }

    /// One reconcile tick of the effect path, for integration tests that
    /// prove an inbox intent passes through its prompt hooks unchanged.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn run_reconcile_tick_for_tests(self: &Arc<Self>) -> usize {
        self.run_reconcile_tick().await
    }

    /// Test fixture: give the inbox the same activity observation a host event supplies.
    #[cfg(any(test, feature = "test-support"))]
    pub fn observe_inbox_activity_for_tests(&self, session: &str, idle: bool) {
        let at = now_ms();
        // Unit fixtures can change activity within one millisecond. A refused
        // busy attempt needs a strictly newer idle observation before retry.
        #[cfg(test)]
        let at = self
            .core_ctx
            .session_activity
            .get(session)
            .map_or(at, |(_, previous)| at.max(previous.saturating_add(1)));
        let event = serde_json::from_value(json!({"type":"session_status","sessionID":session,
            "status":{"state":if idle{"idle"}else{"active"}}}))
        .expect("a fixture canonical status decodes");
        crate::inbox::family_f::observe_activity(
            self.store.as_ref(),
            self.core_ctx.session_activity.as_ref(),
            &event,
            at,
        );
    }

    #[cfg(test)]
    pub(crate) fn prepare_pi_runner_head_for_tests(&self, session: &str, root: &Path) {
        use prefrontal_core_store::agent_registry::{
            AgentResidence, ResidenceHarness, ResidenceState,
        };
        use rusqlite::OptionalExtension;
        let conn = rusqlite::Connection::open(&self.core_ctx.sqlite_path).unwrap();
        let head = conn.query_row(
            "SELECT agent_id FROM agent WHERE terminal_reason IS NULL AND json_extract(residence_address_json,'$.session')=?1",
            [session], |row| row.get::<_, String>(0),
        ).optional().unwrap().unwrap_or_else(|| {
            let head = format!("head-{session}");
            self.store.register_inbox_test_head(&head, "pi", session).unwrap();
            head
        });
        let bound = self
            .store
            .runner_head_binding(&head)
            .unwrap()
            .is_some_and(|binding| {
                binding.harness == "pi"
                    && binding.native_session == session
                    && binding.adopted_at_ms.is_some()
            });
        if !bound {
            let row = self.store.get_agent_row(&head).unwrap().unwrap();
            let scope = self.store.session_scope_for_agent(&head).unwrap();
            let project = row
                .project_id
                .clone()
                .unwrap_or_else(|| format!("runner-fixture:{head}"));
            // Old host fixtures used assistant/workspace-head roles. A current
            // runner adopts Head rows; preserve the fixture's identity and scope.
            let previous = row.residence;
            let destination = AgentResidence {
                machine_id: previous
                    .as_ref()
                    .map(|residence| residence.machine_id.clone())
                    .unwrap_or_else(|| {
                        self.store
                            .ensure_local_machine_binding()
                            .unwrap()
                            .machine_id
                    }),
                harness: ResidenceHarness::Pi,
                address_json: json!({"v":1,"route":"runner","session":session,
                    "registration_id":format!("runner:thalamus-harness:{session}"),
                    "project_root":root,"project_id":project,"connection_epoch":1,"generation":1})
                .to_string(),
                epoch: previous.as_ref().map_or(0, |residence| residence.epoch + 1),
                state: ResidenceState::Live,
            };
            let now = now_ms();
            // Seed the initial rig, rather than performing a management move:
            // a move would advance the scope epoch pinned by committed request
            // and response samples.
            self.store.with_board_write_for_test(|conn| conn.execute("UPDATE agent SET role='head',project_id=?2,residence_harness='pi',residence_address_json=?3,
                residence_epoch=?4,residence_state='live',generation=generation+1,updated_at_ms=?5,residence_machine_id=?6 WHERE agent_id=?1",
                rusqlite::params![head, project, destination.address_json, destination.epoch, now, destination.machine_id])).unwrap();
            if scope.is_some() {
                conn.execute(
                    "UPDATE session_scope SET harness='pi',bound_session=?2 WHERE agent_id=?1",
                    rusqlite::params![head, format!("pi:{session}")],
                )
                .unwrap();
            } else {
                self.store.register_head_session_scope(&head, now).unwrap();
            }
            let binding = prefrontal_core_store::runner_head::RunnerHeadBinding {
                agent_id: head.clone(),
                runner_module: "thalamus-harness".into(),
                harness: "pi".into(),
                native_session: session.into(),
                project_root: root.to_string_lossy().into_owned(),
                model: json!({"provider":"test","model":"test"}),
                plan: crate::runtime_tests::others::inbox_runner_head_queue::builtin_head_plan(),
                plan_identity: format!("plan-{session}"),
                host_started_at_ms: None,
                adopted_at_ms: None,
            };
            self.store.record_runner_head_plan(&binding, now).unwrap();
            assert!(self
                .store
                .mark_runner_head_host_started(&head, &binding.plan_identity, now)
                .unwrap());
            assert!(self
                .store
                .mark_runner_head_adopted(&head, &binding.plan_identity, now)
                .unwrap());
        }
        // A native Pi attach records this directory alongside its residence.
        // Sidekick answer storage and session-addressed routing read that fact.
        // The candidate row must name a project. A head registered without a
        // project id gets `runner-fixture:{head}`, the id the binding above
        // falls back to.
        let candidate_project = self
            .store
            .get_agent_row(&head)
            .unwrap()
            .unwrap()
            .project_id
            .unwrap_or_else(|| format!("runner-fixture:{head}"));
        conn.execute("INSERT INTO primary_session_evidence(session_id,directory,last_activity_ms,origin_dir,project_id,project_id_provisional,project_id_provisional_since)
            VALUES(?1,?2,?3,?2,?4,0,NULL) ON CONFLICT(session_id) DO UPDATE SET directory=excluded.directory",
            rusqlite::params![session, root.to_string_lossy(), now_ms(), candidate_project]).unwrap();
    }

    #[cfg(test)]
    pub(crate) fn elapse_runner_quiet_window_for_tests(&self, session: &str) {
        let head = self
            .store
            .find_live_agent_id_by_residence_session("pi", session)
            .unwrap()
            .unwrap();
        let cutoff = now_ms() - 60_001;
        let conn = rusqlite::Connection::open(&self.core_ctx.sqlite_path).unwrap();
        // These delivery tests do not test the ordinary one-minute idle window.
        // Seed an elapsed window instead of changing the production admission rule.
        conn.execute("UPDATE inbox_item SET created_at_ms=?2 WHERE target_kind='head' AND target_id=?1
            AND principal!='user' AND family NOT IN ('ask_wake','parent_question_reminder') AND created_at_ms>?2",
            rusqlite::params![head, cutoff]).unwrap();
        conn.execute("UPDATE inbox_attempt SET sending_at_ms=?2 WHERE target_kind='head' AND target_id=?1 AND sending_at_ms>?2",
            rusqlite::params![head, cutoff]).unwrap();
        conn.execute("UPDATE runner_head_observation SET observation_json=json_set(observation_json,'$.last_turn_end_ms',?2)
            WHERE agent_id=?1 AND json_extract(observation_json,'$.last_turn_end_ms')>?2",
            rusqlite::params![head, cutoff]).unwrap();
    }

    /// Boot sweep: recover `starting` tasks whose create intent already settled.
    pub async fn run_settled_create_recovery(self: &Arc<Self>) -> usize {
        self.work
            .task_lifecycle_run_settled_create_recovery(self.owned_work_ports())
            .await
    }

    /// The FAST candidacy tick: scan the candidacy map for completion candidates
    /// and spawn a gate eval for each (under the semaphore). Independent of events: a
    /// poll-observed OR event-observed idle is sufficient (an independent driver). The
    /// `Arc<Self>` lets each spawned eval outlive the tick. Returns the number spawned.
    pub async fn run_candidacy_tick(self: &Arc<Self>) -> usize {
        {
            let _ = [
                PendingToolIdleArm::RevivalContinuation,
                PendingToolIdleArm::SilentStallProbe,
            ];
            self.work
                .task_lifecycle_run_candidacy_tick(self.owned_work_ports())
                .await
        }
    }

    pub async fn run_status_sweep(self: &Arc<Self>) -> Result<(), ManagerOpError> {
        self.work
            .task_lifecycle_run_status_sweep(self.owned_work_ports())
            .await
    }

    /// The latest busy/idle reading this core process holds for `session_id`, with the time it
    /// was recorded. The map starts empty at every boot, so a reading here was observed since the
    /// last restart; `None` means unknown (never idle). A busy reading is re-stamped by every
    /// streamed delta, so its time is the last activity, not the start of the turn. Reads memory
    /// only: it never probes a host.
    /// Wakes after any session's busy/idle activity changes (the activity
    /// fleet rows report).
    pub fn subscribe_session_activity_changes(&self) -> tokio::sync::watch::Receiver<u64> {
        self.core_ctx.session_activity.subscribe_changes()
    }

    /// The fleet view `fleet.status` and `fleet.status_watch` serve. Its
    /// writer starts on first use or at boot (`FleetView::start`).
    pub fn fleet_view(&self) -> &Arc<crate::fleet_status::FleetView> {
        self.fleet_view.get_or_init(|| {
            crate::fleet_status::FleetView::new(
                Arc::clone(&self.store),
                Arc::clone(&self.core_ctx.session_activity),
            )
        })
    }

    /// Wakes after `session_id`'s display projection is created or removed.
    pub fn subscribe_display_projection_changes(
        &self,
        session_id: &str,
    ) -> tokio::sync::watch::Receiver<u64> {
        self.display_projection_signals.subscribe(session_id)
    }

    fn notify_display_projection_change(&self, session_id: &str) {
        self.display_projection_signals.notify(session_id);
    }

    pub fn session_activity_reading(&self, session_id: &str) -> Option<(&'static str, i64)> {
        self.core_ctx
            .session_activity_states
            .lock()
            .expect("session activity states poisoned")
            .get(session_id)
            .copied()
    }

    pub(crate) fn observe_runner_head_activity(&self, session_id: &str, busy: bool, at: i64) {
        let event = CanonicalEvent::SessionStatus {
            session_id: session_id.to_owned(),
            status: if busy {
                CanonicalStatus::Active
            } else {
                CanonicalStatus::Idle
            },
        };
        // Runner observations also drive the fleet view and inbox readiness,
        // which share the same activity tracker as plugin turn events.
        crate::inbox::family_f::observe_activity(
            self.store.as_ref(),
            self.core_ctx.session_activity.as_ref(),
            &event,
            at,
        );
        self.fold_transcript_activity_state(&event, at);
    }

    /// The time to persist through `observe_board_idle` for one sample. `ingest_canonical_event`
    /// records the host's real `CanonicalStatus::Active` transition as `("busy", at)` in
    /// `session_activity_states`; a busy sample uses that time when it is available, so the
    /// durable busy clock dates the turn from when it began rather than from this pass's poll.
    pub(crate) fn board_idle_observation_at(
        &self,
        session_id: &str,
        is_idle: bool,
        sampled_at: i64,
    ) -> i64 {
        if is_idle {
            return sampled_at;
        }
        self.core_ctx
            .session_activity_states
            .lock()
            .expect("session activity states poisoned")
            .get(session_id)
            .filter(|(state, at)| *state == "busy" && *at <= sampled_at)
            .map_or(sampled_at, |(_, at)| *at)
    }

    /// Pass-scoped canonical-directory index in store activity order. The store batches
    /// eligibility; canonicalize failure keeps the raw path, as the point lookup did.
    pub(crate) fn board_lane_session_index(&self) -> HashMap<PathBuf, String> {
        build_board_lane_session_index(
            self.store
                .list_primary_board_session_evidence()
                .unwrap_or_default(),
            |_| true,
        )
    }

    /// Run safety-net drains independently of provider status polling.
    ///
    /// Every pass is built through [`heap_future`]: awaited inline, an unoptimized build
    /// reserves a stack slot for each pass's future in this one poll frame (546 KB on
    /// macOS arm64 with 18 passes), and that frame stays under every nested pass.
    pub async fn run_drains(self: &Arc<Self>) {
        // Scope the existing task-local label across each step's awaits. Restoring
        // it afterwards leaves calls between steps under the enclosing drains label.
        macro_rules! step {
            ($name:literal, $work:expr) => {{
                let _label = crate::worker_liveness::drains_pass::DrainsStepLabel::enter($name);
                $work
            }};
        }
        // The steps that start from every non-terminal task share one census, which
        // each of them refreshes for the rows that changed since the step before.
        let now = now_ms();
        // Durable mason reports must be recovered even when no candidacy or missed-event
        // probe survives a restart. Do this before any failure or reminder consumer runs.
        step!(
            "mason_report_recovery",
            heap_future(|| self
                .work
                .worker_liveness_recover_mason_reports(self.work_context().ports, now))
            .await
        );
        // After recovering terminal declarations, handle provider loss before other delivery passes.
        step!(
            "unreadable_providers",
            heap_future(|| self
                .work
                .drain_unreadable_providers(self.owned_work_ports(), now))
            .await
        );
        step!(
            "tripped_breakers",
            heap_future(|| self.work.drain_tripped_breakers(self.work_context().ports)).await
        );
        step!(
            "pending_errors",
            heap_future(|| self.work.drain_pending_errors(self.work_context().ports)).await
        );
        step!(
            "session_error_auto_resumes",
            heap_future(|| self
                .work
                .drain_session_error_auto_resumes(self.work_context().ports, now))
            .await
        );
        // Process sustained-idle workers first so their final declaration is recorded before any
        // revival or failure nudge can be sent.
        step!(
            "worker_post_prompt_liveness",
            heap_future(|| self.run_worker_post_prompt_liveness(now)).await
        );
        step!(
            "revival_generation_checks",
            heap_future(|| self.run_revival_generation_checks(now)).await
        );
        step!(
            "revival_prompt_delivery_checks",
            heap_future(|| self.run_revival_prompt_delivery_checks(now)).await
        );
        step!(
            "worker_failure_consumers",
            heap_future(|| self.run_worker_failure_consumers(now)).await
        );
        step!(
            "silent_stall_detector",
            heap_future(|| self.run_silent_stall_detector(now)).await
        );
        step!(
            "owned_execution_stalls",
            heap_future(|| self
                .work
                .run_owned_execution_stalls(self.work_context().ports, now))
            .await
        );
        step!(
            "degenerate_output_detector",
            heap_future(|| self
                .work
                .worker_liveness_run_degenerate_output_detector(self.work_context().ports, now))
            .await
        );
        // The stall watchdog reads transcripts and runs bounded machine probes for every
        // running worker; it runs on its own task so none of that can delay the passes after
        // it. Its own guard keeps at most one pass running.
        if !self.work.stall_watchdog.pass_running() {
            let runtime = Arc::clone(self);
            tokio::spawn(prefrontal_core::write_ledger::store_labelled(
                "worker_liveness.stall_watchdog",
                heap_future(move || async move {
                    runtime
                        .work
                        .worker_liveness_run_stall_watchdog(runtime.work_context().ports, now)
                        .await;
                }),
            ));
        }
        step!(
            "stall_ladder",
            heap_future(|| self.run_stall_ladder(now)).await
        );
        let work_cx = self.work_context();
        step!(
            "answered_parent_asks",
            heap_future(|| self
                .work
                .deliver_answered_llm_runner_parent_asks(&work_cx, now))
            .await
        );
        step!(
            "ask_silence",
            heap_future(|| self.run_ask_silence_pass(now)).await
        );
        crate::forwarding_provider::tool_display::drain_ask_completions(&self.core_ctx);
        self.spawn_phone_push_redispatch(now);
        step!(
            "parent_renudge",
            heap_future(|| self.work.run_parent_renudge(self.work_context().ports, now)).await
        );
        self.inbox.prune_inbox_maintenance(now);
        step!(
            "board_liveness",
            heap_future(|| self.run_board_liveness_pass(now)).await
        );
        let _ = self.store.prune_primary_session_evidence(
            now.saturating_sub(PRIMARY_SESSION_EVIDENCE_RETENTION_MS),
        );
        // A post may have committed just before core stopped. Resume its frozen
        // recipients even when no caller retries and no new room event arrives.
        if let Err(error) = self.store.drain_room_post_fanout(64) {
            crate::log_throttle::throttled!(warn, "rooms.fanout_retry", error.to_string(); %error, "rooms.fanout.retry");
        }
        // Answers, silence-gate proceeds, ask wakes and reminders recorded by
        // the passes above are inbox items. Deliver them on this same cadence,
        // as their direct sends were, instead of waiting for the slow
        // recovery cadence's pass. Claims are fenced in the store, so this
        // pass and the recovery one never deliver an item twice.
        let _ = step!(
            "inbox_scheduler",
            heap_future(|| self.run_inbox_scheduler_pass()).await
        );
    }

    fn silence_loops_enabled(&self) -> bool {
        match self.store.cadence_silence_loops_enabled() {
            Ok(enabled) => enabled,
            Err(e) => {
                eprintln!("[manager] cadence config read failed: {e}");
                false
            }
        }
    }

    /// Record a freshly asked blocking question's parent wake by calling the helper
    /// directly, not through prefrontal's own management request handler.
    /// The inbox scheduler delivers the notice when its parent is available; the periodic
    /// parent-renudge sweep remains the backstop if this immediate recording fails.
    pub async fn wake_parent_for_ask(&self, params: Value) -> Result<Value, ManagerOpError> {
        self.work
            .task_lifecycle_wake_parent_for_ask_op(params)
            .await
    }

    pub(crate) async fn run_unconditional_completion_sweep(&self, now: i64) -> usize {
        self.work
            .worker_liveness_run_unconditional_completion_sweep(self.work_context().ports, now)
            .await
    }

    async fn run_worker_failure_consumers(&self, now: i64) {
        self.work
            .worker_liveness_run_worker_failure_consumers(self.work_context().ports, now)
            .await
    }

    async fn run_revival_generation_checks(&self, now: i64) {
        self.work
            .worker_liveness_run_revival_generation_checks(self.work_context().ports, now)
            .await
    }

    /// Fail revived runs whose prompt never reached the worker session, by name, once the
    /// prompt-delivery deadline has passed; the completion path refuses to complete them.
    async fn run_revival_prompt_delivery_checks(&self, now: i64) {
        self.work
            .task_lifecycle_run_revival_prompt_delivery_checks(self.work_context().ports, now)
            .await;
    }

    /// Detect OpenCode workers whose event-fed activity went quiet without any terminal event. Host
    /// status and transcript watermarks are independent evidence: a newly-open assistant row may be
    /// busy, but the same unfinished row cannot prove liveness after its watermark stays frozen.
    /// Provider epoch changes bypass normal age gates once so a cut host turn starts this sustained
    /// observation immediately after re-registration.
    async fn run_silent_stall_detector(self: &Arc<Self>, now: i64) {
        {
            let _ = [
                PendingToolIdleArm::DeadOpenDetector,
                PendingToolIdleArm::CompletedUndeclared,
            ];
            heap_future(|| {
                self.work
                    .worker_liveness_run_silent_stall_detector(self.work_context().ports, now)
            })
            .await
        }
    }

    /// On each normal worker-drain pass, check running workers after a transport-resume
    /// prompt. A durable handled marker alone is insufficient when the worker produces no output,
    /// so activity evidence comes from candidacy `last_activity_ms` and the host's canonical
    /// transcript; elapsed wall-clock time alone never proves that the worker generated.
    async fn run_worker_post_prompt_liveness(self: &Arc<Self>, now: i64) {
        {
            let _ = PendingToolIdleArm::FinalizeNudge;
            self.work
                .worker_liveness_run_worker_post_prompt_liveness(self.work_context().ports, now)
                .await
        }
    }

    /// The stall watchdog ladder: for each SOFT-GATED session
    /// (the gate returned Wait* and no activity has cleared it), once it has been soft-
    /// gated ≥ STALL_NUDGE_AFTER_MS, send up to MAX_STALL_NUDGE_ATTEMPTS continuation
    /// nudges (a `prompt_session` effect re-prompting the worker to finish); past
    /// STALL_TERMINALIZE_AFTER_MS soft-gated, terminalize it `stalled` (resumeAllowed).
    /// Activity clears the soft-gate (handled in the candidacy fold), resetting the ladder.
    async fn run_stall_ladder(self: &Arc<Self>, now: i64) {
        heap_future(|| {
            self.work
                .worker_liveness_run_stall_ladder(self.work_context().ports, now)
        })
        .await
    }
}

/// Whether an ask has been answered, canceled or auto-proceeded.
fn ask_settled(ask: &AskRequest) -> bool {
    ask.answered_at.is_some() || ask.canceled_at.is_some() || ask.auto_proceeded_at.is_some()
}

pub(crate) fn observe_run_row(run: &prefrontal_core_store::ObserveRunRecord) -> Value {
    let detail = serde_json::from_str::<Value>(&run.detail_json).unwrap_or(Value::Null);
    let mut row = json!({
        "ordinal": run.ordinal,
        "kind": run.kind,
        "runKey": run.run_key,
        "sessionId": run.session_id,
        "projectRoot": run.project_root,
        "model": run.model,
        "startedAtMs": run.started_at_ms,
        "state": run.state,
    });
    if let Some(finished) = run.finished_at_ms {
        row["finishedAtMs"] = json!(finished);
    }
    if let Some(preview) = detail.get("preview").and_then(Value::as_str) {
        row["preview"] = json!(truncate_wire_preview(preview, 500));
    }
    if let Some(error_code) = detail.get("errorCode").and_then(Value::as_str) {
        row["errorCode"] = json!(error_code);
    }
    if let Some(usage) = detail.get("usage") {
        row["usage"] = usage.clone();
    }
    row
}

/// First primary session per canonical directory in candidate order, matching
/// the per-root `find` this pass-scoped index replaced.
fn build_board_lane_session_index(
    candidates: Vec<PrimarySessionEvidence>,
    is_primary: impl Fn(&str) -> bool,
) -> HashMap<PathBuf, String> {
    let mut index = HashMap::new();
    let mut canonical_paths = HashMap::<String, PathBuf>::new();
    for candidate in candidates {
        let canonical = canonical_paths
            .entry(candidate.directory.clone())
            .or_insert_with(|| {
                std::fs::canonicalize(&candidate.directory)
                    .unwrap_or_else(|_| PathBuf::from(&candidate.directory))
            });
        if index.contains_key(canonical) {
            continue;
        }
        if is_primary(&candidate.session_id) {
            index.insert(canonical.clone(), candidate.session_id);
        }
    }
    index
}

use crate::core_config::global_config_path as global_prefrontal_config_path;

async fn user_actively_present(threshold_seconds: f64) -> bool {
    match host_probes::read_local_idle_seconds().await {
        Some(idle) => idle < threshold_seconds,
        None => false,
    }
}

#[cfg(test)]
fn format_peer_message_age(from_ms: i64, to_ms: i64) -> String {
    let elapsed_ms = to_ms.saturating_sub(from_ms).max(0);
    let seconds = elapsed_ms / 1000;
    if seconds < 60 {
        return format!("{seconds}s");
    }
    let minutes = seconds / 60;
    if minutes < 60 {
        return format!("{minutes}m");
    }
    let hours = minutes / 60;
    if hours < 24 {
        let remaining = minutes % 60;
        return if remaining > 0 {
            format!("{hours}h {remaining}m")
        } else {
            format!("{hours}h")
        };
    }
    let days = hours / 24;
    let remaining = hours % 24;
    if remaining > 0 {
        format!("{days}d {remaining}h")
    } else {
        format!("{days}d")
    }
}

// Peer/room injections are wrapped WHOLE in <system-reminder> (inner semantic
// tags preserved): the envelope is the ONE discriminator UIs use to separate
// real user messages from system-injected ones. Trailing read/reply instructions
// live INSIDE the envelope: they are system-authored framing, and outside it
// they render as user prose.

/// Closing line of a directly delivered peer message. It names the message's
/// own pmid in the same form the peer_inbox read reply uses: without it, agents
/// replied with the pmid of their own earlier send, the only one they held.
#[cfg(test)]
fn peer_message_reply_line(pmid: &str, one_way: bool) -> String {
    if one_way {
        return "One-way notice: replies aren't possible.".to_string();
    }
    let pmid = escape_peer_attr(pmid);
    format!("Reply with peer_send(reply_to_pmid=\"{pmid}\", message=\"…\").")
}

#[cfg(test)]
fn build_peer_message_prompt(message: &PeerMessageRecord, now: i64) -> String {
    system_reminder(
        &[
            format!(
                "<peer-message pmid=\"{}\" from=\"{}\" sent=\"{} ago\">",
                escape_peer_attr(&message.id),
                escape_peer_attr(&message.from_name),
                format_peer_message_age(message.created_at, now)
            ),
            message.body.clone(),
            "</peer-message>".to_string(),
            peer_message_reply_line(&message.id, message.one_way),
        ]
        .join("\n"),
    )
}

/// Stable identity for a medium/low digest, derived from every member rather than random-ID order.
/// Sorting makes the identity independent of query order while membership changes always re-key it.
#[cfg(test)]
fn peer_digest_identity(batch: &[PeerMessageRecord]) -> String {
    let mut member_ids = batch
        .iter()
        .map(|message| message.id.as_str())
        .collect::<Vec<_>>();
    member_ids.sort_unstable();
    crate::worktree::sha256_hex16(&member_ids.join("\0"))
}

#[cfg(test)]
fn build_peer_digest_notice(batch: &[PeerMessageRecord], now: i64) -> String {
    let mut lines = vec![format!("<peer-message-digest count=\"{}\">", batch.len())];
    for message in batch {
        lines.push(format!(
            "- pmid={} from=\"{}\" urgency={} sent=\"{} ago\": {}",
            escape_peer_attr(&message.id),
            escape_peer_attr(&message.from_name),
            message.urgency.as_str(),
            format_peer_message_age(message.created_at, now),
            truncate_peer_preview(&message.body),
        ));
        if message.one_way {
            lines.push(peer_message_reply_line(&message.id, true));
        }
    }
    lines.push("</peer-message-digest>".to_string());
    lines.push(
        "A backlog of peer messages was delivered together. Read each in full with peer_inbox(action=\"read\", pmid=...): triage by urgency."
            .to_string(),
    );
    system_reminder(&lines.join("\n"))
}

#[cfg(test)]
fn build_peer_message_notice(message: &PeerMessageRecord, now: i64) -> String {
    let mut lines = vec![
        format!(
            "<peer-message-notice pmid=\"{}\" from=\"{}\" urgency=\"medium\" sent=\"{} ago\">",
            escape_peer_attr(&message.id),
            escape_peer_attr(&message.from_name),
            format_peer_message_age(message.created_at, now)
        ),
        truncate_peer_preview(&message.body),
        "</peer-message-notice>".to_string(),
    ];
    if message.one_way {
        lines.push(peer_message_reply_line(&message.id, true));
    }
    lines.push(format!("Read it in full with peer_inbox(action=\"read\", pmid=\"{}\") when you reach a stopping point: no need to break focus now.", message.id));
    system_reminder(&lines.join("\n"))
}

fn athena_consult_not_found(message: &str) -> bool {
    let message = message.to_ascii_lowercase();
    message.contains("consult ") && message.contains(" was not found")
}

#[cfg(test)]
mod effect_reconcile_tests;
#[cfg(test)]
pub(crate) mod tests {
    use crate::room_service::{
        room_hint_resolution_probe, RetiredRoomHint, RoomHintKey, RoomHintMemberKey,
    };
    use crate::runtime_tests::consult_worktree::consult::{
        create_runtime_consult, merge_round_with_slug_identical_subjects_fixture,
        FakeRouteCooldownRecorder,
    };
    #[test]
    fn template_datetime_notice_is_not_linked_to_phone_messages() {
        let sample: serde_json::Value = serde_json::from_str(include_str!(
            "../../../test-vectors/template-datetime-v1/session-read-opencode2.json"
        ))
        .unwrap();
        let page = crate::llm_runner_consumer::read_page_from_wire_value(sample).unwrap();
        let mut reply = super::runner_transcript_page(page);
        let row = &mut reply["messages"][0];
        let notice_id = row["messageId"].as_str().unwrap().to_owned();
        row["text"] = serde_json::json!("Now: Wed 18 Nov 22:52Z");
        let mut user = row.clone();
        user["messageId"] = serde_json::json!("person-message");
        user.as_object_mut().unwrap().remove("notice");
        reply["messages"].as_array_mut().unwrap().push(user);
        let turns = super::ManagerRuntime::phone_message_transcript_turns(&reply);
        assert_eq!(turns.len(), 1);
        assert_eq!(turns[0].message_id, "person-message");
        let ids = std::collections::HashMap::from([
            (notice_id, "wrong-id".to_owned()),
            ("person-message".to_owned(), "person-id".to_owned()),
        ]);
        super::ManagerRuntime::decorate_phone_message_turns(&mut reply, &ids);
        assert!(reply["messages"][0].get("clientMessageId").is_none());
        assert_eq!(reply["messages"][1]["clientMessageId"], "person-id");
    }

    #[tokio::test]
    async fn slow_store_access_recovery_phases_label_store_calls_across_awaits() {
        let runtime = runtime();
        let watch = RecoveryPhaseWatch::default();
        prefrontal_core::write_ledger::store_labelled(RECOVERY_LOOP_PASS, async {
            watch.enter("inbox_scheduler");
            tokio::task::yield_now().await;
            runtime.store.set_next_store_read_delay_for_test(1_050);
            runtime.store.diagnostics_running_masons().unwrap();

            watch.idle();
            tokio::task::yield_now().await;
            runtime.store.set_next_store_read_delay_for_test(1_050);
            runtime.store.diagnostics_running_masons().unwrap();
        })
        .await;

        let findings = runtime.store.slow_store_access();
        for expected in ["recovery_loop:inbox_scheduler", "recovery_loop"] {
            let finding = findings
                .iter()
                .find(|finding| finding.label == expected)
                .unwrap_or_else(|| panic!("missing {expected} store access: {findings:?}"));
            assert_eq!(finding.count, 1);
        }
        assert_eq!(prefrontal_core::write_ledger::current_store_label(), None);
    }

    #[tokio::test]
    async fn slow_store_access_background_scopes_name_the_pass() {
        let runtime = runtime();
        let label = runtime
            .run_cadence_pass("worker_liveness", async {
                tokio::task::yield_now().await;
                prefrontal_core::write_ledger::current_store_label()
            })
            .await
            .flatten();
        assert_eq!(label.as_deref(), Some("worker_liveness"));
        let (send, mut receive) = tokio::sync::mpsc::unbounded_channel();
        let task = runtime.spawn_supervised_cadence(
            "phone_watch_evaluation",
            std::time::Duration::from_secs(60),
            move || {
                let send = send.clone();
                async move {
                    send.send(prefrontal_core::write_ledger::current_store_label())
                        .unwrap();
                }
            },
        );
        let label = tokio::time::timeout(std::time::Duration::from_secs(5), receive.recv())
            .await
            .unwrap()
            .flatten();
        task.abort();
        assert_eq!(label.as_deref(), Some("phone_watch_evaluation"));
    }

    #[test]
    fn worker_ask_push_attribution_uses_its_owning_head() {
        let (_dir, runtime, head_agent_id) = crate::consent_test_support::runtime();
        let task = runtime
            .store
            .record_task(
                &RecordTaskInput {
                    background_task_id: "push-attribution-worker".into(),
                    parent_session_id: Some("ses_head".into()),
                    status_snapshot: "running".into(),
                    ..RecordTaskInput::default()
                },
                1,
            )
            .unwrap();
        runtime
            .store
            .set_task_session("push-attribution-worker", "ses_worker", task.row_version, 2)
            .unwrap();

        let attribution = runtime
            .ask_push_attribution_for_session("ses_worker")
            .expect("worker asks should be attributed to their owning head");
        assert_eq!(attribution.agent_id, head_agent_id);
        assert_eq!(attribution.agent_name, "ALF");
        assert!(attribution.agent_id.as_bytes().len() <= 64);
        assert!(runtime
            .ask_push_attribution_for_session("ses_head")
            .is_some_and(|head| head.agent_id == head_agent_id && head.agent_name == "ALF"));
        assert!(runtime
            .ask_push_attribution_for_session("session-without-a-head")
            .is_none());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn retention_does_not_park_the_board_read_executor() {
        use std::time::{Duration, Instant};
        let (_dir, runtime, _agent) = crate::consent_test_support::runtime();
        runtime
            .store
            .seed_board_boot_agent_for_tests(
                "ag_retention_reader",
                "retention-reader",
                prefrontal_core_store::agent_registry::AgentRole::Head,
            )
            .unwrap();
        let before = runtime
            .store
            .board_agent_state("ag_retention_reader", &Default::default())
            .unwrap();
        let store = Arc::clone(&runtime.store);
        let (held_tx, held_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let released = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let writer_released = Arc::clone(&released);
        let writer = std::thread::spawn(move || {
            store
                .with_board_write_for_test(|_| {
                    held_tx.send(()).unwrap();
                    // Hold the writer until the board read below has returned. The
                    // timeout only ends a test whose executor stayed parked.
                    let _ = release_rx.recv_timeout(Duration::from_secs(10));
                    writer_released.store(true, std::sync::atomic::Ordering::SeqCst);
                    Ok(())
                })
                .unwrap();
        });
        held_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        let started = Instant::now();
        let recovery_runtime = Arc::clone(&runtime);
        let recovery = tokio::spawn(async move {
            recovery_runtime
                .run_retention_maintenance_blocking(now_ms())
                .await;
        });
        // On a single async worker, inline maintenance prevents even this timer
        // and the following warmed board read from running until the writer exits.
        tokio::time::sleep(Duration::from_millis(1)).await;
        let during = runtime
            .store
            .board_agent_state("ag_retention_reader", &Default::default())
            .unwrap();
        let elapsed = started.elapsed();
        // Maintenance is still waiting on the held writer, and the read returned
        // without the writer letting go: inline maintenance would have parked the
        // executor until the writer's timeout released it.
        let still_running = !recovery.is_finished();
        let writer_let_go_first = released.load(std::sync::atomic::Ordering::SeqCst);
        release_tx.send(()).unwrap();
        writer.join().unwrap();
        recovery.await.unwrap();
        assert!(
            still_running && !writer_let_go_first,
            "board read executor parked for {elapsed:?}"
        );
        assert_eq!(
            serde_json::to_value(before).unwrap()["version"],
            serde_json::to_value(during).unwrap()["version"]
        );
    }

    #[tokio::test]
    async fn parked_generation_conflict_health_uses_only_reconciler_snapshot() {
        use super::*;
        use prefrontal_core_store::flow_instance::{InstanceOp, InstanceReply};
        let (_dir, runtime, agent) = crate::consent_test_support::runtime();
        let row = runtime
            .store
            .upsert_flow_instance("parked", &agent, None, None, now_ms())
            .unwrap();
        let marker = runtime
            .store
            .commit_flow_instance_marker(&row.flow_id, InstanceOp::Remove, now_ms())
            .unwrap();
        // The first conflict resends once; a conflict on that resend parks.
        let mut generation = marker.generation;
        for _ in 0..2 {
            if let prefrontal_core_store::flow_instance::ReplyDisposition::Resend {
                generation: resent,
            } = runtime
                .store
                .record_flow_instance_reply(
                    &row.flow_id,
                    generation,
                    InstanceReply::GenerationConflict,
                    now_ms(),
                )
                .unwrap()
            {
                generation = resent;
            }
        }
        let reconciler = runtime.flows.require_flow_reconciler().unwrap();
        let sweep = crate::flow_reconcile::sweep(reconciler, now_ms()).await;
        assert_eq!(sweep.unwrap_err().code, "basal_flow_approvals_required");
        // Keep the SQLite connection locked while probing: a health read that
        // reaches the store would deadlock instead of answering this probe.
        let health = runtime
            .store
            .with_agent_identity_read(|_, _| Ok(runtime.domain_health()))
            .unwrap();
        assert_eq!(health.status, subc_client_rs::HealthStatus::Degraded);
        assert!(health.detail.unwrap().contains("generation_conflict"));
        assert_eq!(
            health.metrics.unwrap()["parkedFlowInstances"],
            json!([{
                "flow_id": row.flow_id, "agent_id": agent,
                "generation": generation, "reason": "generation_conflict"
            }])
        );
    }

    // A rename record names two paths. Exempting the record because its text form
    // begins with the cached-context prefix exempted the DESTINATION too, so moving
    // a tracked file out of that directory read as a clean tree and the gather cache
    // kept serving an answer from before the move. The evidence gate follows the
    // same rule, so both paths read through one parser.
    #[test]
    fn a_rename_out_of_the_cached_context_is_not_exempt() {
        use std::process::Command;

        if Command::new("git").arg("--version").output().is_err() {
            return;
        }
        let repo = prefrontal_test_support::scratch_root().join(format!(
            "gather-rename-exempt-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let context = repo.join(".cortexkit/prefrontal/context");
        std::fs::create_dir_all(&context).unwrap();
        let git = |args: &[&str]| {
            let out = Command::new("git")
                .arg("-C")
                .arg(&repo)
                .args(args)
                .output()
                .unwrap();
            assert!(out.status.success(), "git {args:?}: {out:?}");
        };
        git(&["init", "-q"]);
        git(&["config", "user.name", "r126"]);
        git(&["config", "user.email", "r126@example.invalid"]);
        git(&["config", "commit.gpgsign", "false"]);
        git(&["config", "status.renames", "true"]);
        std::fs::write(context.join("cached.rs"), "fn cached() {}\n").unwrap();
        git(&["add", "-f", ".cortexkit/prefrontal/context/cached.rs"]);
        git(&["commit", "-qm", "baseline"]);

        // Control: an edit that stays inside the cached context is exempt.
        std::fs::write(context.join("cached.rs"), "fn changed() {}\n").unwrap();
        assert!(
            !prefrontal_campaign::gather_evidence::runtime::git_dirty_for_directory(&repo).unwrap(),
            "an edit inside the cached context must stay exempt"
        );
        git(&["checkout", "--", ".cortexkit/prefrontal/context/cached.rs"]);

        // The finding: the destination lives outside the exempt subtree.
        git(&[
            "mv",
            ".cortexkit/prefrontal/context/cached.rs",
            "implementation.rs",
        ]);
        let dirty = prefrontal_campaign::gather_evidence::runtime::git_dirty_for_directory(&repo);
        let _ = std::fs::remove_dir_all(&repo);
        assert!(
            dirty.unwrap(),
            "a tracked file renamed OUT of the cached context is an uncommitted change"
        );
    }

    use super::*;
    use crate::projects_consumer::ProjectsResolveResult;
    use crate::runtime_tests::spec_campaign::gather_evidence::{assistant_message, init_git_repo};

    /// A CAS fence supplied as an integer string is that integer; a fence that
    /// is present but not an integer refuses by name instead of reading as
    /// absent (absent means "fence on the live row", which silently discarded a
    /// caller's stale-state guard).
    #[test]
    fn optional_integer_fence_reads_strings_and_refuses_non_integers() {
        let keys = &["expected_state_version", "expectedStateVersion"];
        assert_eq!(opt_i64_fence(&json!({}), keys).unwrap(), None);
        assert_eq!(
            opt_i64_fence(&json!({"expected_state_version": null}), keys).unwrap(),
            None
        );
        assert_eq!(
            opt_i64_fence(&json!({"expected_state_version": 7}), keys).unwrap(),
            Some(7)
        );
        assert_eq!(
            opt_i64_fence(&json!({"expectedStateVersion": " 7 "}), keys).unwrap(),
            Some(7)
        );
        let refused = opt_i64_fence(&json!({"expected_state_version": "seven"}), keys)
            .expect_err("a non-integer fence must refuse, never read as absent");
        assert!(
            refused.message.contains("expected_state_version"),
            "{}",
            refused.message
        );
        assert!(
            opt_i64_fence(&json!({"expected_state_version": 7.5}), keys).is_err(),
            "a fraction is not a fence"
        );
    }
    /// A projects registry that cannot be read must not read as "this project
    /// has no workspace": agent.create answers activation_gap, not
    /// unresolved_workspace, so an operator retries instead of re-registering.
    #[test]
    fn workspace_authority_reports_unavailable_when_enumeration_fails() {
        use crate::agent_registry_ops::{WorkspaceAuthority, WorkspaceAuthorityOutcome};
        use crate::projects_consumer::{
            EnumeratedProject, ProjectsEnumerateResult, UnavailableCause,
        };

        let failed = RuntimeWorkspaceAuthority::from_enumeration(Err(UnavailableCause::Transport));
        assert_eq!(
            failed.resolve_project("pj-known"),
            WorkspaceAuthorityOutcome::Unavailable
        );

        let placed = RuntimeWorkspaceAuthority::from_enumeration(Ok(ProjectsEnumerateResult {
            workspaces: Vec::new(),
            projects: vec![EnumeratedProject {
                rootless: false,
                project_id: "pj-known".into(),
                name: "known".into(),
                workspace_id: Some("ws-1".into()),
                ref_kind: "local".into(),
                roots: vec!["/tmp/known".into()],
                root_records: None,
                implicit: false,
                device_fingerprint: None,
                last_route_activity_ms: None,
            }],
            generation: 1,
        }));
        assert_eq!(
            placed.resolve_project("pj-known"),
            WorkspaceAuthorityOutcome::Resolved {
                workspace_id: "ws-1".into()
            }
        );
        assert_eq!(
            placed.resolve_project("pj-other"),
            WorkspaceAuthorityOutcome::Unresolved
        );
    }

    /// A syntactically broken operator config answers a status token that
    /// carries the parse position; a valid or absent file answers none.
    #[test]
    fn global_config_status_token_names_the_parse_position() {
        let _guard = crate::knowhow::TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root = prefrontal_test_support::scratch_root()
            .join(format!("config-token-{}-{nonce}", std::process::id()));
        std::fs::create_dir_all(root.join("cortexkit")).unwrap();
        let previous = std::env::var_os("XDG_CONFIG_HOME");
        std::env::set_var("XDG_CONFIG_HOME", &root);
        let path = root.join("cortexkit/prefrontal.jsonc");

        assert_eq!(
            ManagerRuntime::global_config_status_token(1),
            None,
            "absent file is valid"
        );
        std::fs::write(
            &path,
            "{ \"agents\": { \"mason\": { \"model\": \"x\", \"high\" } } }",
        )
        .unwrap();
        let token = ManagerRuntime::global_config_status_token(2).expect("broken file tokens");
        assert!(
            token.starts_with("CFG! prefrontal.jsonc:1:"),
            "token names file:line:column, never the subsystem: {token}"
        );
        std::fs::write(&path, "{ \"agents\": {} }").unwrap();
        assert_eq!(
            ManagerRuntime::global_config_status_token(3),
            None,
            "valid again"
        );

        match previous {
            Some(value) => std::env::set_var("XDG_CONFIG_HOME", value),
            None => std::env::remove_var("XDG_CONFIG_HOME"),
        }
        let _ = std::fs::remove_dir_all(&root);
    }

    /// A config error that changes is logged at once, even inside the window
    /// that keeps an unchanged error from repeating; otherwise the log goes on
    /// showing an error the file no longer has.
    #[test]
    fn operator_config_error_that_changes_is_logged_inside_the_repeat_window() {
        let path = std::path::Path::new("/config/prefrontal.jsonc");
        let mut last = None;
        let first = operator_config_log_line(Some("broken at 1:2"), &mut last, 1_000, path);
        assert!(first.is_some_and(|line| line.contains("broken at 1:2")));
        assert_eq!(
            operator_config_log_line(Some("broken at 1:2"), &mut last, 2_000, path),
            None,
            "an unchanged error waits for the repeat window"
        );
        let changed = operator_config_log_line(Some("broken at 7:9"), &mut last, 3_000, path)
            .expect("a different error is logged inside the window");
        assert!(changed.contains("broken at 7:9"), "{changed}");
        assert_eq!(last, Some(("broken at 7:9".to_owned(), 3_000)));
        assert_eq!(
            operator_config_log_line(Some("broken at 7:9"), &mut last, 4_000, path),
            None
        );
        assert!(operator_config_log_line(
            Some("broken at 7:9"),
            &mut last,
            3_000 + OPERATOR_CONFIG_ERROR_RELOG_MS,
            path
        )
        .is_some_and(|line| line.contains("still broken")));
        assert!(operator_config_log_line(None, &mut last, 5_000_000, path)
            .is_some_and(|line| line.contains("parses again")));
        assert_eq!(last, None);
    }

    #[test]
    fn lane_session_index_keeps_the_first_primary_per_directory_and_raw_unresolvable_paths() {
        let dir = prefrontal_test_support::scratch_root().join(format!(
            "lane-index-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let real = dir.to_string_lossy().into_owned();
        let candidate = |session: &str, directory: &str| PrimarySessionEvidence {
            session_id: session.to_string(),
            directory: directory.to_string(),
            last_activity_ms: 0,
        };
        let index = build_board_lane_session_index(
            vec![
                candidate("ses_worker", &real),
                candidate("ses_primary_first", &real),
                candidate("ses_primary_later", &real),
                candidate("ses_primary_alias", &format!("{real}/.")),
                candidate("ses_ghost", "/nonexistent/lane-index-ghost"),
            ],
            |session| session.starts_with("ses_primary") || session == "ses_ghost",
        );
        let canonical = std::fs::canonicalize(&dir).unwrap();
        assert_eq!(
            index.get(&canonical).map(String::as_str),
            Some("ses_primary_first"),
            "activity order decides; a non-primary earlier candidate never claims the directory"
        );
        assert_eq!(
            index
                .get(Path::new("/nonexistent/lane-index-ghost"))
                .map(String::as_str),
            Some("ses_ghost"),
            "an unresolvable directory keys on its raw path, as the per-root lookup did"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn shared_ctx_wires_only_composition_root_capabilities() {
        let runtime = runtime();
        assert!(Arc::ptr_eq(
            &runtime.shared_ctx.route_client,
            &runtime.core_ctx.route_cooldown_recorder
        ));
        assert_eq!(
            Arc::strong_count(&runtime.shared_ctx.configuration),
            1,
            "the composition root owns the configuration through SharedCtx rather than an ambient duplicate"
        );
        assert!(runtime.shared_ctx.clock.now_ms() > 0);
    }

    use crate::runtime_tests::lifecycle::task_lifecycle::{
        acknowledge_inbox_notice, completion_notice, enqueue_operation_runtime, flush_inbox,
        group_b_count, group_b_notice, group_b_text, land_group_b_notice,
        mark_session_error_resume_delivered, mason_plan_spec, next_inbox_notice,
        operational_notice, parent_notices, provider_retry_fixture, rearm_pending_error,
        record_answered_parent_ask, record_pending_user_clarification_ask, register_parent_head,
        register_parent_heads, seed_admitted_mason_plan, seed_finalize_rejection_campaign,
        seed_running_routed_session, set_pi_head_idle, subscribe_runner_head, task_with_parent,
        unconditional_sweep_declaration, unconditional_sweep_message, BrocaWorkerTest,
        ACCESS_DENIED_SESSION_ERROR, CAPACITY_SESSION_ERROR, GENERIC_SESSION_ERROR,
        WEBSOCKET_1006_SESSION_ERROR,
    };
    crate::session_notice::session_notice_manager_tests!();
    include!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/src/ask_busy_delivery_tests.rs"
    ));

    mod phone_message_idempotency {
        use super::*;
        include!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/src/phone_message_tests.rs"
        ));
    }

    #[test]
    fn recovery_loop_telemetry_census_includes_every_phase_mutation_proof() {
        let src = include_str!("manager_runtime.rs");
        let maintenance_src = include_str!("manager_runtime/worktree_maintenance.rs");
        assert!(
            src.contains(
                "\"delivery_backfill\",\n                    phase_started,\n                    usize::from(launched)",
            ),
            "removing the delivery_backfill phase record must redden the telemetry census"
        );
        assert!(
            maintenance_src
                .contains("recovery_telemetry.record_millis(\n            \"evidence_reclaim\","),
            "removing the evidence_reclaim phase record must redden the telemetry census"
        );
        assert!(
            maintenance_src.contains(
                "recovery_telemetry.record_bytes(\n            \"terminal_cache_purge\","
            ),
            "removing the terminal_cache_purge phase record must redden the telemetry census"
        );
        let mut telemetry = RecoveryIterationTelemetry::begin();
        for (index, phase) in RECOVERY_LOOP_TELEMETRY_PHASES.iter().enumerate() {
            telemetry.record(phase, Instant::now(), index);
        }
        let summary = telemetry.summary_line();
        for phase in RECOVERY_LOOP_TELEMETRY_PHASES {
            assert!(
                summary.contains(&format!("{phase}=")),
                "removing the {phase} phase record must redden the telemetry census"
            );
        }
        assert_eq!(
            telemetry.phases.len(),
            RECOVERY_LOOP_TELEMETRY_PHASES.len(),
            "every recovery phase contributes exactly one duration and population sample"
        );
        let mut byte_telemetry = RecoveryIterationTelemetry::begin();
        byte_telemetry.record_bytes("terminal_cache_purge", 7, 11);
        assert!(
            byte_telemetry
                .summary_line()
                .contains("terminal_cache_purge=7ms/11bytes"),
            "terminal cache telemetry reports reclaimed bytes instead of row count"
        );
        assert!(
            src.contains(
                "let effects_reconciled = recovery_rt.run_reconcile_tick().await;\n                recovery_telemetry.record(\n                    \"effect_reconciliation\",",
            ),
            "effect_reconciliation must still await the full reconcile tick before later phases"
        );
        assert!(
            src.contains(
                "let row_results = schedule_driver_contract::run_bounded_per_provider_work(\n            ready,\n            schedule_driver_contract::DEFAULT_DEAD_HOST_PROBES_PER_PROVIDER,",
            ),
            "dropping bounded per-provider reconcile work must redden the telemetry census"
        );
    }

    /// A product owner that never finishes must not hold the recovery loop. While the wake
    /// owner is stuck, the health snapshot keeps refreshing and effect reconciliation keeps
    /// running once per cadence period, and the stuck owner is not started a second time.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_hung_product_owner_does_not_stop_snapshot_refresh_or_reconciliation() {
        let runtime = runtime();
        let probe = Arc::clone(&runtime.recovery_cadence_probe);
        probe.cadence_ms.store(50, Ordering::SeqCst);
        *probe.hung_owner.lock().unwrap() = Some(DerivedRecoveryDriver::WakeExternalEvents);
        let recovery = runtime.spawn_recovery_cadence();

        let mut snapshot_times = BTreeSet::new();
        let give_up = std::time::Instant::now() + std::time::Duration::from_secs(20);
        while (snapshot_times.len() < 4 || probe.reconcile_ticks.load(Ordering::SeqCst) < 3)
            && std::time::Instant::now() < give_up
        {
            snapshot_times.insert(runtime.health_store_snapshot.lock().unwrap().computed_at);
            // A write that re-arms the owner while its run is still in flight makes it due
            // again at once; only the single-flight guard stops a second copy starting.
            if probe.hung_owner_starts.load(Ordering::SeqCst) > 0 {
                runtime.mark_product_recovery_due(DerivedRecoveryDriver::WakeExternalEvents);
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        recovery.abort();

        assert_eq!(
            probe.hung_owner_starts.load(Ordering::SeqCst),
            1,
            "the hung owner must have started exactly once and still be running"
        );
        // The first value is the never-refreshed default, so four values are three refreshes.
        assert!(
            snapshot_times.len() >= 4,
            "the health snapshot must keep refreshing while an owner hangs; saw {snapshot_times:?}"
        );
        assert!(
            probe.reconcile_ticks.load(Ordering::SeqCst) >= 3,
            "effect reconciliation must keep running while an owner hangs; saw {} ticks",
            probe.reconcile_ticks.load(Ordering::SeqCst)
        );
    }

    #[test]
    fn recovery_phase_watch_reports_each_whole_bound_once_while_the_phase_runs() {
        let watch = RecoveryPhaseWatch::default();
        let bound = std::time::Duration::from_millis(100);
        assert_eq!(watch.overrun_report(Instant::now(), bound), None);
        let started = watch.enter("effect_reconciliation");
        assert_eq!(watch.overrun_report(started + bound / 2, bound), None);
        let first = watch
            .overrun_report(started + bound + bound / 2, bound)
            .expect("crossing the bound reports the running phase");
        assert!(first.contains("phase effect_reconciliation still running elapsed=150ms"));
        assert_eq!(
            watch.overrun_report(started + bound * 2 - bound / 10, bound),
            None,
            "one report per whole bound"
        );
        assert!(watch.overrun_report(started + bound * 2, bound).is_some());
        watch.idle();
        assert_eq!(watch.overrun_report(started + bound * 5, bound), None);
    }

    fn record_due_prompt_intent(runtime: &ManagerRuntime, effect_id: &str, owner: &str, now: i64) {
        use prefrontal_core::effects::store::EffectStore;
        runtime
            .store
            .record_intent(
                &RecordIntentInput {
                    effect_id: effect_id.into(),
                    task_id: None,
                    effect_type: "prompt_session".into(),
                    target_session: Some("ses_prompt".into()),
                    owner_provider: owner.into(),
                    intent_epoch: 1,
                    transport: Some("in_process".into()),
                    payload_json: "{}".into(),
                    reconcile_deadline: Some(now + 60_000),
                },
                now,
            )
            .unwrap();
        runtime
            .store
            .reschedule_reconcile(effect_id, now - 1)
            .unwrap();
    }

    async fn wait_for_reconcile_hold_entries(runtime: &ManagerRuntime, expected: usize) {
        for _ in 0..2_000 {
            if runtime.reconcile_tick_hold.entered.load(Ordering::SeqCst) == expected {
                return;
            }
            tokio::task::yield_now().await;
        }
        panic!(
            "expected {expected} reconcile rows to enter before release; saw {}",
            runtime.reconcile_tick_hold.entered.load(Ordering::SeqCst)
        );
    }

    /// The Broca owner can reconcile two due intents at a time; a third waits.
    #[tokio::test]
    async fn reconcile_tick_two_same_provider_intents_enter_before_either_releases_and_a_third_waits(
    ) {
        let runtime = runtime();
        let now = now_ms();
        for index in 0..3 {
            record_due_prompt_intent(
                &runtime,
                &format!("prompt-a-{index}"),
                BROCA_SUBSTRATE_OWNER,
                now,
            );
        }
        runtime
            .reconcile_tick_hold
            .enabled
            .store(true, Ordering::SeqCst);

        let tick_runtime = Arc::clone(&runtime);
        let join = tokio::spawn(async move { tick_runtime.run_reconcile_tick().await });
        wait_for_reconcile_hold_entries(&runtime, 2).await;

        let by_provider = runtime
            .reconcile_tick_hold
            .entered_by_provider
            .lock()
            .expect("reconcile tick hold poisoned")
            .clone();
        assert_eq!(
            by_provider.get(BROCA_SUBSTRATE_OWNER).copied(),
            Some(2),
            "cap 2 must admit two same-provider rows before either is released"
        );
        for _ in 0..50 {
            tokio::task::yield_now().await;
        }
        assert_eq!(
            runtime.reconcile_tick_hold.entered.load(Ordering::SeqCst),
            2,
            "the third same-provider row must wait for a permit until one of the first two releases"
        );
        assert!(
            !join.is_finished(),
            "the tick must not return while ready rows are still held"
        );

        runtime
            .reconcile_tick_hold
            .released
            .store(true, Ordering::SeqCst);
        runtime.reconcile_tick_hold.release.notify_waiters();
        let processed = join.await.expect("reconcile tick join");
        assert_eq!(processed, 3);
    }

    /// Persona-seat recovery is the next residual phase after effect reconciliation.
    /// Dropping the join on ready rows would let that phase start while host waits
    /// are still in flight.
    #[tokio::test]
    async fn reconcile_tick_does_not_return_until_every_ready_row_settles() {
        let runtime = runtime();
        let now = now_ms();
        record_due_prompt_intent(&runtime, "prompt-join-0", BROCA_SUBSTRATE_OWNER, now);
        record_due_prompt_intent(&runtime, "prompt-join-1", BROCA_SUBSTRATE_OWNER, now);
        runtime
            .reconcile_tick_hold
            .enabled
            .store(true, Ordering::SeqCst);

        let tick_runtime = Arc::clone(&runtime);
        let next_phase_started = Arc::new(AtomicBool::new(false));
        let next_phase_flag = Arc::clone(&next_phase_started);
        let join = tokio::spawn(async move {
            let processed = tick_runtime.run_reconcile_tick().await;
            next_phase_flag.store(true, Ordering::SeqCst);
            processed
        });
        wait_for_reconcile_hold_entries(&runtime, 2).await;
        assert!(
            !next_phase_started.load(Ordering::SeqCst),
            "the next recovery phase must not start until every reconcile row has settled"
        );
        assert!(
            !join.is_finished(),
            "dropping the per-row join would finish the tick while rows are still held"
        );

        runtime
            .reconcile_tick_hold
            .released
            .store(true, Ordering::SeqCst);
        runtime.reconcile_tick_hold.release.notify_waiters();
        let processed = join.await.expect("reconcile tick join");
        assert_eq!(processed, 2);
        assert!(next_phase_started.load(Ordering::SeqCst));
    }

    /// A panic in a recovery pass ends only that run of the loop: the supervisor counts it under
    /// `recovery_loop` with the phase it died in and restarts the loop, so later passes still run
    /// and the first clean pass ends the streak.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_panicking_recovery_pass_is_counted_and_the_loop_keeps_running() {
        let runtime = runtime();
        let probe = Arc::clone(&runtime.recovery_cadence_probe);
        probe.cadence_ms.store(50, Ordering::SeqCst);
        probe.panicking_passes.store(2, Ordering::SeqCst);
        let recovery = runtime.spawn_recovery_cadence();

        let recovered = |runtime: &ManagerRuntime| {
            runtime
                .cadence_panics
                .snapshot()
                .get(RECOVERY_LOOP_PASS)
                .is_some_and(|panics| panics.total == 2 && panics.consecutive == 0)
        };
        let give_up = std::time::Instant::now() + std::time::Duration::from_secs(20);
        while !recovered(&runtime) && std::time::Instant::now() < give_up {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        recovery.abort();

        let panics = runtime
            .cadence_panics
            .snapshot()
            .get(RECOVERY_LOOP_PASS)
            .cloned()
            .expect("a panicking recovery pass must be counted");
        assert_eq!(
            panics.total, 2,
            "the loop must be restarted after the first panic to reach the second"
        );
        assert_eq!(
            panics.consecutive, 0,
            "a clean pass after the restarts must end the streak"
        );
        assert_eq!(
            panics.last_message,
            "phase room_deadline_recovery: injected recovery pass panic"
        );
    }

    /// A loop started with `spawn_supervised_cadence` keeps its schedule through panicking
    /// passes: each panic is counted under the pass name and the next finished run ends the
    /// streak.
    #[tokio::test(start_paused = true)]
    async fn a_supervised_cadence_loop_keeps_running_through_panicking_passes() {
        let runtime = runtime();
        let runs = Arc::new(AtomicUsize::new(0));
        let loop_runs = Arc::clone(&runs);
        let handle =
            runtime.spawn_supervised_cadence("test_cadence", Duration::from_secs(1), move || {
                let run = loop_runs.fetch_add(1, Ordering::SeqCst);
                async move {
                    if run < 2 {
                        panic!("test cadence run {run} exploded");
                    }
                }
            });
        for _ in 0..20 {
            if runs.load(Ordering::SeqCst) >= 4 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        handle.abort();

        assert!(
            runs.load(Ordering::SeqCst) >= 4,
            "the loop must keep ticking after a panicking pass; it ran {} time(s)",
            runs.load(Ordering::SeqCst)
        );
        let panics = runtime.cadence_panics.snapshot()["test_cadence"].clone();
        assert_eq!((panics.total, panics.consecutive), (2, 0));
        assert_eq!(panics.last_message, "test cadence run 1 exploded");
    }

    /// Latch: boot recovery never runs again after a panic, so clean runs of every other pass
    /// must not clear its streak. Health stays degraded for the rest of the process.
    #[tokio::test]
    async fn a_one_shot_pass_panic_keeps_health_degraded_while_other_passes_run_clean() {
        let runtime = runtime();
        let one_shot = "boot_recovery";
        let panicked: Option<()> = runtime
            .run_cadence_pass(one_shot, async { panic!("one-shot pass exploded") })
            .await;
        assert_eq!(panicked, None);
        for pass in [
            "candidacy_tick",
            "promote_queued",
            "persona_catalog_refresh",
            "status_sweep",
            "drains",
            "flow_template_expiry",
            "late_result_poll",
            "write_ledger_fold",
            "board_subscription_rebuild",
            "core_config_poll",
            "flow_recovery",
            "broca_run_event_wakes",
            RECOVERY_LOOP_PASS,
        ] {
            for _ in 0..3 {
                assert_eq!(runtime.run_cadence_pass(pass, async { 1 }).await, Some(1));
            }
        }

        let panics = runtime.cadence_panics.snapshot();
        assert_eq!(
            panics[one_shot].consecutive, 1,
            "a clean run of another pass must not end the {one_shot} streak"
        );
        let health = runtime.domain_health();
        assert_eq!(health.status, subc_client_rs::HealthStatus::Degraded);
        assert!(
            health
                .detail
                .as_deref()
                .is_some_and(|detail| detail.contains("(1 pass(es) panicking)")),
            "health must keep naming the latched one-shot pass: {:?}",
            health.detail
        );
    }

    /// A panic while handling one batch of Broca run-event wakes must not end the wake loop:
    /// it is counted under `broca_run_event_wakes`, and the next wake's clean batch ends the
    /// streak.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_panicking_run_event_wake_batch_is_counted_and_the_wake_loop_keeps_serving() {
        let runtime = runtime();
        runtime
            .recovery_cadence_probe
            .panicking_run_event_batches
            .store(1, Ordering::SeqCst);
        let serving_rt = Arc::clone(&runtime);
        let serving = tokio::spawn(async move { serving_rt.serve_broca_run_event_wakes().await });
        let wake_pass = |runtime: &ManagerRuntime| {
            runtime
                .cadence_panics
                .snapshot()
                .get("broca_run_event_wakes")
                .cloned()
                .unwrap_or_default()
        };
        // Becoming attached wakes the worker loop once; detaching first makes it a change.
        let wake = || {
            runtime.core_ctx.broca_run_events.detached("test re-attach");
            runtime.core_ctx.broca_run_events.attached();
        };
        async fn wait_until(
            runtime: &ManagerRuntime,
            done: impl Fn(&ManagerRuntime) -> bool,
        ) -> bool {
            let give_up = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while !done(runtime) {
                if std::time::Instant::now() >= give_up {
                    return false;
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
            true
        }

        wake();
        assert!(
            wait_until(&runtime, |rt| wake_pass(rt).total == 1).await,
            "the panicking batch must be counted"
        );
        wake();
        let recovered = wait_until(&runtime, |rt| wake_pass(rt).consecutive == 0).await;
        serving.abort();
        assert!(
            recovered,
            "the wake loop must serve the next batch after a panic; saw {:?}",
            wake_pass(&runtime)
        );
        assert_eq!(wake_pass(&runtime).total, 1);
        assert_eq!(
            wake_pass(&runtime).last_message,
            "injected run-event wake batch panic"
        );
    }

    super::wake_runtime_tests::wake_external_events_manager_tests_items!();
    crate::bus::room_consumer::room_consumer_manager_tests_items!();
    crate::bus::wake_consumer::wake_consumer_manager_tests_items!();
    crate::bus::peer_consumer::peer_consumer_manager_tests_items!();

    crate::runtime_tests::runner::llm_runner_consumer::llm_runner_consumer_manager_tests_items!();

    fn census_effect_intent(task_id: Option<&str>, target_session: Option<&str>) -> EffectIntent {
        EffectIntent {
            effect_id: "read-collapse-census".into(),
            task_id: task_id.map(str::to_string),
            effect_type: "notify_parent".into(),
            target_session: target_session.map(str::to_string),
            owner_provider: "provider-old".into(),
            intent_epoch: 0,
            transport: Some("in_process".into()),
            payload_json: json!({
                "scope": {
                    "directory": "/untrusted/fallback",
                    "project_id": "project-fallback"
                }
            })
            .to_string(),
            status: EffectStatus::SentPending,
            result_json: None,
            error_code: None,
            error_json: None,
            reconcile_attempts: 0,
            next_reconcile_at: Some(0),
            reconcile_deadline: None,
            terminal_reason: None,
            settled_at: None,
            created_at: 0,
        }
    }

    fn denied_counter() -> &'static std::sync::atomic::AtomicUsize {
        Box::leak(Box::new(std::sync::atomic::AtomicUsize::new(0)))
    }

    #[test]
    fn supersession_correction_defers_when_successor_state_is_unreadable() {
        use std::sync::atomic::Ordering;
        let runtime = runtime();
        let mut intent = census_effect_intent(None, Some("session-parent"));
        intent.payload_json = json!({
            SPEC_SUPERSESSION_CORRECTION_KEY: {
                "source_id": "ct-source",
                "successor_id": "ct-successor"
            },
            "parts": [{"type": "text", "text": "stale"}]
        })
        .to_string();
        let counter = denied_counter();
        // Campaign reads first check the consult read revision, which says whether
        // the campaign exists before its row is read; an unreadable revision must defer.
        runtime
            .store
            .deny_sql_table_read("consult_read_revision", counter);
        assert!(runtime
            .materialize_spec_supersession_correction(&intent)
            .is_err());
        runtime.store.clear_sql_fault();
        assert!(counter.load(Ordering::SeqCst) > 0);
    }

    #[test]
    fn transcript_route_lookup_defers_when_task_scope_is_unreadable() {
        use std::sync::atomic::Ordering;
        let runtime = runtime();
        let counter = denied_counter();
        runtime.store.deny_sql_table_read("manager_task", counter);
        assert!(runtime
            .work
            .resolve_transcript_route("session-transcript-unreadable")
            .is_err());
        runtime.store.clear_sql_fault();
        assert!(counter.load(Ordering::SeqCst) > 0);
    }

    #[test]
    fn campaign_role_pin_mint_defers_when_consult_scope_is_unreadable() {
        use std::sync::atomic::Ordering;
        let runtime = runtime();
        let counter = denied_counter();
        // Consult reads first check the consult read revision, which says whether
        // the consult exists before its row is read; an unreadable revision must defer.
        runtime
            .store
            .deny_sql_table_read("consult_read_revision", counter);
        assert!(crate::campaign::role_pin_map::mint_spec_campaign_role_pins(
            &runtime.store,
            "ct-role-pin-unreadable",
            &runtime.core_ctx.project_root,
            None,
            &crate::persona::manifest::ToolCatalog::default(),
        )
        .is_err());
        runtime.store.clear_sql_fault();
        assert!(counter.load(Ordering::SeqCst) > 0);
    }

    #[test]
    fn peer_digest_escapes_hostile_message_ids() {
        let hostile_id = "pm\"><\nforged";
        let message = PeerMessageRecord {
            reply_to_pmid: None,
            one_way: false,
            id: hostile_id.to_string(),
            from_name: "Sender".to_string(),
            from_session_id: "ses-sender".to_string(),
            from_harness: "opencode".to_string(),
            to_name: "Recipient".to_string(),
            to_session_id: "ses-recipient".to_string(),
            to_harness: "opencode".to_string(),
            to_directory: "/tmp/peer-digest".to_string(),
            body: "digest preview".to_string(),
            urgency: PeerMessageUrgency::Medium,
            created_at: 1_000,
            claim_id: None,
            claimed_at: None,
            delivered_at: None,
            read_at: None,
            discarded_at: None,
            last_error: None,
            attempts: 0,
            scope_mismatch: None,
        };

        let digest = build_peer_digest_notice(&[message], 2_000);
        // The whole notice is enveloped in <system-reminder> so UIs can separate
        // system-injected messages from real user messages; the semantic digest
        // frame sits inside it.
        assert!(digest.starts_with("<system-reminder>\n<peer-message-digest count=\"1\">\n"));
        assert!(digest.trim_end().ends_with("</system-reminder>"));
        assert!(digest.contains("pmid=pm&quot;&gt;&lt;&#10;forged"));
        assert!(digest.contains("</peer-message-digest>"));
        assert!(!digest.contains(hostile_id));
        assert_eq!(
            digest.matches("<peer-message-digest").count(),
            1,
            "the hostile ID must not create another digest frame"
        );
    }

    // Dropping the fire-time size check makes this test reach consult creation instead of returning
    // the typed refusal, so the byte budget cannot silently become advisory.

    // If any validation phase returns early, this test fails because one refusal no
    // longer reports the front-matter, intent, and section defects together.

    // If either remediation sentence is removed, this test fails because the refusal
    // no longer explains the required grammar and draft scaffolder.

    /// A directly delivered peer message names its own pmid and closes with the
    /// reply line peer_inbox uses. Without them agents replied with the pmid of
    /// their own earlier send and were refused.
    #[test]
    fn direct_peer_message_wake_names_its_pmid_and_the_reply_line() {
        let message = PeerMessageRecord {
            reply_to_pmid: None,
            one_way: false,
            id: "pm_direct_wake_1".to_string(),
            from_name: "BIRCH".to_string(),
            from_session_id: "ses_birch".to_string(),
            from_harness: "opencode".to_string(),
            to_name: "ALF".to_string(),
            to_session_id: "ses_alf".to_string(),
            to_harness: "opencode".to_string(),
            to_directory: "/projects/alf".to_string(),
            body: "BIRCH: the census is green".to_string(),
            urgency: prefrontal_core::peer_messages::types::PeerMessageUrgency::High,
            created_at: 1_000,
            claim_id: None,
            claimed_at: None,
            delivered_at: None,
            read_at: None,
            discarded_at: None,
            last_error: None,
            attempts: 0,
            scope_mismatch: None,
        };
        let rendered = build_peer_message_prompt(&message, 12_000);
        assert!(
            rendered.contains(
                "<peer-message pmid=\"pm_direct_wake_1\" from=\"BIRCH\" sent=\"11s ago\">"
            ),
            "wake header must carry the pmid: {rendered}"
        );
        assert!(
            rendered.contains(
                "</peer-message>\nReply with peer_send(reply_to_pmid=\"pm_direct_wake_1\", message=\"…\")."
            ),
            "wake must close with the pmid reply line: {rendered}"
        );
    }

    #[test]
    fn note_primary_session_evidence_stamps_identity_on_a_cutover_store() {
        let rt = runtime();
        let dir = prefrontal_test_support::scratch_root().join(format!(
            "nodark-identity-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .subsec_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let directory = dir.to_string_lossy().into_owned();

        // Legacy row exists BEFORE the cutover shape lands, matching production:
        // the ceremony healed existing rows, then activity touches kept coming.
        rt.store
            .upsert_primary_session_evidence_with_project_identity(
                "ses_nodark_identity",
                &directory,
                &prefrontal_core_store::ProjectIdentitySnapshot::new(
                    (&directory).to_string(),
                    "fixture-project",
                    false,
                    None,
                )
                .unwrap(),
                1_000,
            )
            .unwrap();
        {
            let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
            conn.execute_batch(
                "
                 
                 
                 
                 UPDATE primary_session_evidence
                    SET origin_dir = directory,
                        project_id = 'pj-test-nodark',
                        project_id_provisional = 0,
                        project_id_provisional_since = NULL
                  WHERE session_id = 'ses_nodark_identity';
                 -- The identity resolver reads the provider registry cutover columns;
                 -- a fixture that fakes the cutover shape must carry them too (their
                 -- absence used to be folded into 'no identity' and silently stamped
                 -- a provisional one).
                 
                 
                 
                 
                 
                 
                 CREATE TRIGGER IF NOT EXISTS directory_to_project_nodark_identity_insert
                 BEFORE INSERT ON primary_session_evidence
                 WHEN EXISTS (SELECT 1 FROM directory_to_project_cutover_marker WHERE marker = 'directory_to_project_cutover_v1')
                  AND NOT (typeof(NEW.origin_dir) = 'text' AND length(NEW.origin_dir) > 0
                    AND typeof(NEW.project_id) = 'text' AND length(NEW.project_id) > 0)
                 BEGIN SELECT RAISE(ABORT, 'identity-integrity'); END;",
            )
            .unwrap();
        }

        // The frozen-activity defect: an identity-less upsert on an EXISTING row
        // aborts on the insert trigger before conflict resolution, so activity
        // never advances. The fixed path must stamp identity and advance it.
        assert!(
            rt.work
                .note_primary_session_evidence("ses_nodark_identity", &directory, 2_000),
            "post-cutover activity note must succeed"
        );
        let activity: i64 = {
            let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
            conn.query_row(
                "SELECT last_activity_ms FROM primary_session_evidence WHERE session_id = 'ses_nodark_identity'",
                [],
                |row| row.get(0),
            )
            .unwrap()
        };
        assert_eq!(
            activity, 2_000,
            "activity must advance past the frozen value"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    crate::runtime_tests::runner::worker_liveness::worker_liveness_manager_tests_helpers!();
    crate::runtime_tests::runner::worker_liveness::worker_liveness_manager_tests_items!();

    mod board_primary_tests;
    mod identity_read_tests;
    include!("manager_runtime/registry_placement_fixture.rs");

    pub(crate) fn usage_attempt(
        id: &str,
        registry_context_json: Option<Value>,
        model: Value,
        usage_json: Option<Value>,
    ) -> LlmAttemptRecord {
        LlmAttemptRecord {
            attempt_id: id.to_string(),
            consult_id: "consult-usage".to_string(),
            phase: ConsultPhase::Fanout,
            round: 0,
            subject_key: id.to_string(),
            attempt_n: 1,
            phase_epoch: 0,
            input_evidence_watermark: 0,
            send_payload_json: json!({ "model": model }).to_string(),
            payload_digest: "digest".to_string(),
            registry_context_json: registry_context_json.map(|value| value.to_string()),
            usage_json: usage_json.map(|value| value.to_string()),
            session_id: format!("session-{id}"),
            send_id: format!("send-{id}"),
            state: LlmAttemptState::Replied,
            next_action_at: 0,
            probe_attempts: 0,
            cancel_requested_at: None,
            cancel_grace_at: None,
            result_ref: None,
            rejected_text: None,
            error_json: None,
            late_recovery_status: None,
            created_at: 0,
            sent_at: Some(0),
            settled_at: Some(1),
        }
    }

    #[test]
    fn observe_wire_previews_truncate_on_character_boundaries() {
        let question = format!("{}end", "é".repeat(200));
        let result = format!("{}end", "界".repeat(500));
        let question_preview = truncate_wire_preview(&question, 200);
        let result_preview = truncate_wire_preview(&result, 500);
        assert_eq!(question_preview.chars().count(), 200);
        assert_eq!(result_preview.chars().count(), 500);
        assert!(!question_preview.ends_with("end"));
        assert!(!result_preview.ends_with("end"));
        assert_eq!(
            truncate_wire_preview("x".repeat(200).as_str(), 200).len(),
            200
        );
        assert_eq!(
            truncate_wire_preview("x".repeat(500).as_str(), 500).len(),
            500
        );
    }

    #[test]
    fn observe_wire_sentinel_extraction_accepts_both_result_shapes() {
        assert_eq!(
            synthesis_sentinels(Some(r#"{"sentinels":["gatherer_failed"]}"#)),
            vec!["gatherer_failed"]
        );
        assert_eq!(
            synthesis_sentinels(Some(
                r#"{"header":{"sentinels":["evidence_insufficient"]}}"#
            )),
            vec!["evidence_insufficient"]
        );
    }

    use crate::llm_runner_consumer::LlmRunnerLineageState;
    use prefrontal_core::manager::canonical::{
        CanonicalMessage, CanonicalPart, StopReason, ToolCallState,
    };
    use prefrontal_core_store::dev_descriptor;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn drains_store_access_names_the_step_and_restores_the_outer_label() {
        let runtime = runtime();
        let store = &runtime.store;
        store.set_store_timing_enabled_for_test(true);
        const PROJECTION: &str = "drains:mason_report_recovery:projection";
        prefrontal_core::write_ledger::store_labelled("drains", async {
            // Labelled delays, so the runtime's background reads can't take them.
            store.set_next_store_read_delay_under_label_for_test(PROJECTION, 1_100);
            runtime.run_drains().await;
            assert_eq!(
                prefrontal_core::write_ledger::current_store_label().as_deref(),
                Some("drains")
            );
            store.set_next_store_read_delay_under_label_for_test("drains", 1_100);
            store.load_module_config("drains-label-probe").unwrap();
        })
        .await;
        let findings = store.slow_store_access();
        // Mason report recovery labels each of its phases under its step
        // (`drains:mason_report_recovery:<phase>`); the first read is the
        // recovery projection.
        assert!(
            findings.iter().any(|finding| finding.label == PROJECTION),
            "the blocking-pool task census must retain its drains step: {findings:?}"
        );
        assert!(
            findings.iter().any(|finding| finding.label == "drains"),
            "store work outside a step keeps the enclosing drains label: {findings:?}"
        );
    }

    pub(crate) fn runtime() -> Arc<ManagerRuntime> {
        let scratch = prefrontal_test_support::ScratchDir::new("alfonso-mgr");
        let dir = scratch.path().to_path_buf();
        let desc = dev_descriptor(
            "alfonso-mgr-test",
            dir.join("store.db").to_string_lossy().to_string(),
        );
        let store = Arc::new(
            prefrontal_core_store::open_migrated_for_tests(&desc)
                .expect("open store")
                .with_test_scratch(scratch),
        );
        let runtime = Arc::new(ManagerRuntime::new_with_cooldown_for_tests(
            store,
            dir.join("conn.json"),
            dir.join("store.db"),
            dir,
            Arc::new(FakeRouteCooldownRecorder::default()),
        ));
        runtime.core_ctx.projects_consumer.store(Arc::new(
            crate::task_lifecycle::launch_admission::tests::SingleRootAuthority,
        ));
        runtime
    }

    /// Hold the running budget of the fake project authorities used by launch fixtures.
    pub(crate) fn hold_fixture_project_pools(
        rt: &ManagerRuntime,
    ) -> Vec<crate::project_worker_slots::ProjectSlot> {
        rt.core_config_files()
            .publish(crate::core_config::applied::fixtures::view(
                Some(json!({"workers":{"max_running":1}})),
                None,
            ));
        ["pj-single-fixture", "pj-openai-auth", "pj-foreign"]
            .into_iter()
            .map(|project| rt.work.project_slots.reserve(project, None).unwrap())
            .collect()
    }

    pub(crate) fn hold_task_project_pool(
        rt: &ManagerRuntime,
        task: &ManagerTaskRecord,
    ) -> crate::project_worker_slots::ProjectSlot {
        rt.core_config_files()
            .publish(crate::core_config::applied::fixtures::view(
                Some(json!({"workers":{"max_running":1}})),
                None,
            ));
        let project = crate::task_lifecycle::work_delivery_items::QueuedTask::from_record(task, 0)
            .project
            .unwrap();
        rt.work.project_slots.reserve(&project, Some(1)).unwrap()
    }

    fn runtime_with_core_config(scratch: &Path) -> Arc<ManagerRuntime> {
        let dir = scratch.join("runtime");
        std::fs::create_dir_all(&dir).unwrap();
        let desc = dev_descriptor(
            "alfonso-mgr-core-config",
            dir.join("store.db").to_string_lossy().into_owned(),
        );
        let store =
            Arc::new(prefrontal_core_store::open_migrated_for_tests(&desc).expect("open store"));
        Arc::new(ManagerRuntime::new_for_tests(
            store,
            dir.join("conn.json"),
            dir.join("store.db"),
            dir,
        ))
    }

    fn applied_config(rt: &ManagerRuntime, user: Option<Value>) {
        rt.apply_managed_settings(crate::core_config::applied::fixtures::view(user, None))
            .unwrap();
    }

    #[test]
    fn persona_retention_defaults_to_fourteen_days() {
        let defaults = RetentionAgingConfig::default();
        assert_eq!(defaults.persona_served_material_days, Some(14));
        assert_eq!(defaults.persona_revision_days, Some(90));
        let loaded = retention_aging_config_from_json(&json!({"retention": {}})).unwrap();
        assert_eq!(loaded, defaults);
        assert_eq!(
            loaded.persona_served_material_days,
            PersonaRetentionConfig::default().served_material_days
        );
    }

    #[test]
    fn managed_config_apply_swaps_view_and_reapplies_live_effects() {
        let scratch = prefrontal_test_support::ScratchDir::new("managed-settings-apply");
        let rt = runtime_with_core_config(scratch.path());
        let check_limit = |bytes: i64| {
            let data = rt.store.load_module_config("attachments").unwrap().unwrap();
            let stored: Value = serde_json::from_str(&data).unwrap();
            assert_eq!(stored, json!({"attachments":{"max_bytes":bytes}}));
            assert_eq!(
                crate::attachments::commands::load_max_bytes(rt.store.as_ref()).unwrap(),
                bytes
            );
        };
        applied_config(
            &rt,
            Some(
                json!({"workers":{"max_depth":7},"attachments":{"max_mb":12},"artifacts":{"max_mb":1.5}}),
            ),
        );
        assert_eq!(rt.work.max_depth.load(Ordering::Relaxed), 7);
        assert_eq!(
            rt.core_config_files().latest(None).unwrap()["attachments"]["max_mb"],
            12
        );
        // The limits are set in MB and enforced in bytes.
        check_limit(12 * 1_048_576);
        assert_eq!(
            crate::artifacts_v2::load_max_bytes(rt.store.as_ref()).unwrap(),
            1_572_864
        );

        applied_config(&rt, Some(json!({"workers":{"max_depth":9}})));
        assert_eq!(rt.work.max_depth.load(Ordering::Relaxed), 9);
        assert_eq!(
            rt.core_config_files().latest(None).unwrap()["workers"]["max_depth"],
            9
        );
        check_limit(crate::attachments::commands::DEFAULT_ATTACHMENT_MAX_BYTES);

        let mut invalid = crate::core_config::applied::fixtures::view(Some(json!({})), None);
        invalid.effective = json!({"workers":{"max_depth":3},"unknown":true});
        assert!(rt.apply_managed_settings(invalid).is_err());
        assert_eq!(rt.work.max_depth.load(Ordering::Relaxed), 9);
        assert_eq!(
            rt.core_config_files().latest(None).unwrap()["workers"]["max_depth"],
            9
        );
    }

    #[test]
    fn managed_worker_settings_apply_live_and_revert_when_removed() {
        let scratch = prefrontal_test_support::ScratchDir::new("managed-worker-settings");
        let rt = runtime_with_core_config(scratch.path());
        applied_config(&rt, Some(json!({"workers":{"max_depth":7}})));
        assert_eq!(rt.work.max_depth.load(Ordering::Relaxed), 7);
        applied_config(&rt, None);
        assert_eq!(
            rt.work.max_depth.load(Ordering::Relaxed),
            crate::policy::DEFAULT_WORKER_NESTING
        );
    }

    #[tokio::test]
    async fn all_acknowledged_room_wake_settles_as_success_without_fallback_or_health_degradation()
    {
        assert_empty_room_wake_settles_as_success(false).await;
    }

    #[tokio::test]
    async fn retired_recipient_room_wake_settles_as_success_without_fallback_or_health_degradation()
    {
        assert_empty_room_wake_settles_as_success(true).await;
    }

    /// An acknowledged or retired room recipient is a successful no-op in the
    /// inbox. The post commits its fold item, but acknowledging every post retires
    /// that item before a delivery can claim it. Neither path produces a fallback
    /// notice or health degradation.
    async fn assert_empty_room_wake_settles_as_success(retire_recipient: bool) {
        use prefrontal_core::rooms::store::RoomStore;
        use prefrontal_core::rooms::{AckRoomInput, EnterRoomInput, ReadRoomInput};
        use prefrontal_core_store::agent_registry::{
            AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
        };

        let runtime = runtime();
        let now = now_ms();
        let binding = runtime.store.ensure_local_machine_binding().unwrap();
        let add_agent = |name: &str, session: &str| {
            runtime
                .store
                .claim_for_create(
                    &CreateAgentRow {
                        name: name.to_owned(),
                        tag: name.to_ascii_lowercase(),
                        role: AgentRole::Head,
                        project_id: Some(format!("project-{session}")),
                        workspace_id: Some("workspace-room-noop".into()),
                        persona_ref: None,
                        residence: AgentResidence {
                            machine_id: binding.machine_id.clone(),
                            harness: ResidenceHarness::OpenCode,
                            address_json: format!(
                                r#"{{"server":"room-noop","session":"{session}","version":1}}"#
                            ),
                            epoch: 0,
                            state: ResidenceState::Live,
                        },
                        created_at_ms: now,
                    },
                    Some("workspace-room-noop"),
                )
                .unwrap()
        };
        let chair = add_agent("CHAIR", "room-chair");
        let member = add_agent("MEMBER", "room-member");
        let room_id = "room-no-content";
        let chair_identity = RoomIdentity::new("opencode", "room-chair");
        let member_identity = RoomIdentity::new("opencode", "room-member");
        let mut create = CreateRoomInput::meeting(
            room_id,
            vec![RoomInviteeInput {
                identity: member_identity.clone(),
                agent_id: Some(member.agent_id.clone()),
                display_name: Some(member.name.clone()),
                role: RoomMemberRole::Member,
                last_route: None,
            }],
        );
        create.room_id = Some(room_id.into());
        create.mode = RoomKind::Channel;
        create.join_policy = JoinPolicy::InviteOnly;
        create.chair_display_name = Some(chair.name.clone());
        create.chair_agent_id = Some(chair.agent_id.clone());
        create.now = Some(now);
        prefrontal_core_store::bus_outbox::with_room_caller(&chair_identity, || {
            runtime.store.create_room(&chair_identity, &create)
        })
        .unwrap();
        runtime
            .store
            .enter(
                room_id,
                &member_identity,
                &EnterRoomInput {
                    last_route: None,
                    send_id: None,
                    now: Some(now + 1),
                },
            )
            .unwrap();
        let posted = runtime
            .store
            .post_with_events_with_urgent(
                room_id,
                &chair_identity,
                &RoomPostInput {
                    text: "@MEMBER review the queued notice".into(),
                    reply_to_seq: None,
                    lease_generation: None,
                    send_id: Some("send-room-no-content".into()),
                    now: Some(now + 2),
                },
                false,
            )
            .unwrap();
        crate::wake_external_events::produce_room_posts(&runtime.store, &posted.snapshot).unwrap();
        // The addressed member's fold item commits with the post.
        let target = prefrontal_core_store::inbox::InboxTarget::Head(member.agent_id.clone());
        let items = runtime.store.inbox_pending_items(&target).unwrap();
        assert_eq!(items.len(), 1, "addressed post creates one inbox item");
        assert_eq!(
            items[0].notice.attention,
            cortexkit_role_agent_inbox::post::Attention::Wake
        );
        let item_id = items[0].item_id.clone();
        let post_seq = posted
            .events
            .iter()
            .find(|event| event.kind == RoomEventKind::Post)
            .unwrap()
            .seq;

        if retire_recipient {
            runtime
                .store
                .dispose_agent(&member.agent_id, now + 5)
                .unwrap();
            assert!(
                runtime
                    .store
                    .get_agent_row(&member.agent_id)
                    .unwrap()
                    .unwrap()
                    .terminal
                    .is_some(),
                "retirement retains the row; a missing-row test would not cover this path"
            );
            // A retired recipient's wake is a successful no-op: the claim
            // retires the item instead of leaving it pending forever.
            let claim = runtime
                .store
                .inbox_claim(&prefrontal_core_store::inbox::InboxClaim {
                    target: target.clone(),
                    candidate_ids: vec![item_id.clone()],
                    trigger: prefrontal_core_store::inbox::ClaimTrigger::Wake,
                    expected_residence_epoch: 0,
                    observation: prefrontal_core_store::inbox::ActivityObservation {
                        boot_id: "boot".into(),
                        sequence: 1,
                        idle: true,
                        capabilities: json!({}),
                    },
                    ride_only_ids: vec![],
                    now_ms: now + 5,
                })
                .unwrap();
            // A retired head has no live residence, so the claim answers
            // `Unavailable` before it considers the item: still a successful
            // no-op, and nothing about the retired member is retried.
            assert!(
                matches!(claim, prefrontal_core_store::inbox::ClaimReply::Unavailable),
                "a retired recipient claims nothing: {claim:?}"
            );
            // Disposing the agent already retired its pending items, so the
            // wake ends as a retired item rather than one left pending forever.
            let item = runtime.store.inbox_get(&item_id).unwrap().unwrap();
            assert_eq!(
                item.state,
                cortexkit_role_agent_inbox::read::ItemState::Retired,
                "a retired recipient's item is a successful no-op, not a failure"
            );
        } else {
            // Every post in this fold is acknowledged in the room before delivery.
            // Retiring it as read_in_room is the successful no-op: nothing is
            // claimed or re-fired, and the common assertions below still require
            // no fallback notice or health degradation.
            let served = runtime
                .store
                .read(
                    room_id,
                    &member_identity,
                    &ReadRoomInput {
                        since_seq: 0,
                        limit: None,
                    },
                )
                .unwrap()
                .served_seq;
            runtime
                .store
                .ack_with_events(
                    room_id,
                    &member_identity,
                    &AckRoomInput {
                        ack_seq: post_seq,
                        watermark_seq: Some(served),
                        now: Some(now + 5),
                    },
                )
                .unwrap();
            let claim = runtime
                .store
                .inbox_claim(&prefrontal_core_store::inbox::InboxClaim {
                    target: target.clone(),
                    candidate_ids: vec![item_id.clone()],
                    trigger: prefrontal_core_store::inbox::ClaimTrigger::Wake,
                    expected_residence_epoch: 0,
                    observation: prefrontal_core_store::inbox::ActivityObservation {
                        boot_id: "boot".into(),
                        sequence: 1,
                        idle: true,
                        capabilities: json!({}),
                    },
                    ride_only_ids: vec![],
                    now_ms: now + 6,
                })
                .unwrap();
            assert!(
                matches!(
                    claim,
                    prefrontal_core_store::inbox::ClaimReply::NothingClaimable
                ),
                "a fully read post claims nothing: {claim:?}"
            );
            let item = runtime.store.inbox_get(&item_id).unwrap().unwrap();
            assert_eq!(
                (item.state, item.retired_reason.as_deref()),
                (
                    cortexkit_role_agent_inbox::read::ItemState::Retired,
                    Some("read_in_room")
                ),
                "acknowledging every post retires the fold as a successful no-op"
            );
            assert!(
                item.attempt_id.is_none(),
                "the acknowledged fold is never claimed"
            );
        }

        let quarantined = runtime
            .store
            .bus_health_at(now + 9)
            .unwrap()
            .quarantined_total;
        assert_eq!(quarantined, 0, "the room path never quarantines");
        assert!(
            runtime
                .store
                .list_pending_wake_fires(&member.agent_id)
                .unwrap()
                .is_empty(),
            "the inbox mints no room fire"
        );

        runtime.refresh_health_store_snapshot(now + 11);
        assert_eq!(
            runtime.domain_health_at(now + 11).status,
            subc_client_rs::HealthStatus::Ok,
            "a settled room notice does not degrade health"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn cut_replica_read_states_pair_only_committed_reads_and_keep_storage_errors() {
        use crate::agent_registry_ops::*;
        let rt = runtime();
        let initial = rt.status().unwrap();
        assert!(initial["agentPlacement"].is_null());
        crate::identity_test_support::await_first_identity_import(&rt.store);
        for state in ["awaiting_import", "import_committed"] {
            rt.store
                .with_agent_identity_read(|c, _| {
                    c.execute("UPDATE agent_identity_cutover SET state=?1", [state])
                        .map(|_| ())
                })
                .unwrap();
            for (op, params) in [
                (OP_RESOLVE, json!({"agent_id":"agent_00000001"})),
                (OP_RESOLVE_NAME, json!({"name":"Ada"})),
                (OP_LIST, json!({})),
                (OP_AVATAR_READ, json!({"agentIds":["agent_00000001"]})),
                (OP_GITHUB_IDENTITY, json!({"agent_id":"agent_00000001"})),
            ] {
                assert_eq!(
                    rt.dispatch_agent_registry(op, params)
                        .await
                        .unwrap_err()
                        .code,
                    "registry_not_activated",
                    "{state} {op}"
                );
            }
            assert_eq!(
                rt.dispatch_agent_registry(OP_LIST, json!({"activated_only":true}))
                    .await
                    .unwrap(),
                json!({"agents":[]})
            );
            assert_eq!(rt.run_agent_registry_recovery().await, 0);
        }
        let wire: Value =
            serde_json::from_str(include_str!("../tests/fixtures/agent-identity/wire.json"))
                .unwrap();
        let snapshot = serde_json::from_value(wire["snapshot"].clone()).unwrap();
        let epoch = rt.store.begin_agent_identity_sync("states").unwrap();
        rt.store
            .replace_agent_identity_snapshot(&snapshot, epoch, 2)
            .unwrap();
        let resolved = rt
            .dispatch_agent_registry(OP_RESOLVE, json!({"agent_id":"agent_00000001"}))
            .await
            .unwrap();
        assert_eq!(resolved["incarnation"], "0123456789abcdef");
        assert_eq!(resolved["generation"], 7);
        assert_eq!(resolved["agent"]["agent_generation"], 4);
        assert_eq!(
            rt.dispatch_agent_registry(OP_LIST, json!({"activated_only":true}))
                .await
                .unwrap(),
            json!({"agents":[]})
        );
        assert_eq!(
            rt.dispatch_agent_registry(OP_PEER_ROSTER, json!({"workspace_id":"ws-a"}))
                .await
                .unwrap_err()
                .code,
            "registry_not_activated"
        );
        rt.activate_agent_identity_replica().unwrap();
        seed_registry_placement(&rt, "8");
        assert_eq!(
            rt.dispatch_agent_registry(OP_PEER_ROSTER, json!({"workspace_id":"ws-a"}))
                .await
                .unwrap()["peers"][0]["name"],
            "Ada"
        );
        let health = rt.status().unwrap();
        assert_eq!(health["agentIdentity"]["cutoverState"], "active");
        assert_eq!(health["agentPlacement"]["watermark"], "8");
        rt.store
            .with_agent_identity_read(|c, _| c.execute_batch("DROP VIEW agent"))
            .unwrap();
        assert_eq!(
            rt.dispatch_agent_registry(OP_RESOLVE, json!({"agent_id":"agent_00000001"}))
                .await
                .unwrap_err()
                .code,
            "store_error"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn active_compatibility_identity_reads_use_replica_with_zero_upstream_calls() {
        use crate::agent_registry_ops::*;
        struct Held(std::sync::atomic::AtomicUsize);
        #[async_trait::async_trait]
        impl crate::agent_identity_relay::IdentityRelay for Held {
            async fn call(
                &self,
                _: &str,
                _: Value,
            ) -> Result<Value, crate::agent_identity_relay::RelayFailure> {
                self.0.fetch_add(1, Ordering::SeqCst);
                Err(crate::agent_identity_relay::RelayFailure::NotSent(
                    "identity route held".into(),
                ))
            }
        }
        let rt = runtime();
        crate::identity_test_support::await_first_identity_import(&rt.store);
        let wire: Value =
            serde_json::from_str(include_str!("../tests/fixtures/agent-identity/wire.json"))
                .unwrap();
        let epoch = rt.store.begin_agent_identity_sync("held-route").unwrap();
        rt.store
            .replace_agent_identity_snapshot(
                &serde_json::from_value(wire["snapshot"].clone()).unwrap(),
                epoch,
                2,
            )
            .unwrap();
        rt.activate_agent_identity_replica().unwrap();
        seed_registry_placement(&rt, "placement");
        let held = Arc::new(Held(std::sync::atomic::AtomicUsize::new(0)));
        rt.set_identity_relay(held.clone());
        // Start an uncompleted resnapshot. Compatibility reads must retain the
        // last committed payload and its pair instead of calling the held route.
        rt.store
            .begin_agent_identity_sync("resnapshot-held")
            .unwrap();
        for (op, p) in [
            (OP_RESOLVE, json!({"agent_id":"agent_00000001"})),
            (OP_RESOLVE_NAME, json!({"name":"Ada"})),
            (OP_RESOLVE_NAME, json!({"name":"Nobody"})),
            (OP_LIST, json!({})),
            (OP_AVATAR_READ, json!({"agentIds":["agent_00000001"]})),
            (OP_GITHUB_IDENTITY, json!({"agent_id":"agent_00000001"})),
            (OP_PEER_ROSTER, json!({"workspace_id":"ws-a"})),
        ] {
            let reads_before = rt.store.connection_access_call_count();
            let writes_before = rt.store.writer_access_call_count();
            let r = tokio::time::timeout(
                Duration::from_millis(500),
                rt.dispatch_agent_registry(op, p),
            )
            .await
            .expect("local identity read waited on a route")
            .unwrap();
            assert_eq!(
                rt.store.connection_access_call_count() - reads_before,
                1,
                "{op} must use one snapshot"
            );
            assert_eq!(
                rt.store.writer_access_call_count(),
                writes_before,
                "{op} must not acquire the writer"
            );
            assert_eq!(r["incarnation"], "0123456789abcdef", "{op}");
            assert_eq!(r["generation"], 7, "{op}");
            if let Some(a) = r.get("agent") {
                assert_eq!(a["agent_generation"], 4);
                assert_eq!(a["reachability"], json!({"state":"unknown"}));
                assert!(a.get("residence").is_none());
            }
        }
        assert_eq!(
            held.0.load(Ordering::SeqCst),
            0,
            "request-path identity read proxy is forbidden"
        );
    }

    #[test]
    fn ambient_default_resolver_census_is_fenced_in_test_builds() {
        let scratch = prefrontal_core_store::enable_test_ambient_root();
        let fixture = scratch.to_str().unwrap();
        // Pool slots and hydration caches use the same worktree container resolver.
        for root in [None, Some("auto".to_string())] {
            let config = crate::worktree::WorktreesConfig {
                root,
                ..Default::default()
            };
            let panic =
                std::panic::catch_unwind(|| crate::worktree::pool_path_prefix(&config, fixture));
            let error = panic.expect_err("unfenced worktree/pool/hydration defaults must panic");
            let message = error
                .downcast_ref::<String>()
                .map(String::as_str)
                .or_else(|| error.downcast_ref::<&str>().copied())
                .unwrap();
            assert!(
                message.contains("ManagerRuntime::fenced_for_tests()"),
                "{message}"
            );
        }
        let runtime =
            runtime_with_cooldown_recorder(Arc::new(FakeRouteCooldownRecorder::default()));
        let config = runtime.core_ctx.worktrees.lock().unwrap().clone();
        let container = crate::worktree::pool_path_prefix(&config, fixture).unwrap();
        let (build_config, build_slots) = crate::build_budget::locations().unwrap();
        let roots = [
            ("worktree container", PathBuf::from(config.root.unwrap())),
            ("pool container", container.clone()),
            ("hydrated caches", container.join("bg_fixture/target")),
            ("build-slot directory", build_slots),
            ("build-slot config", build_config),
            ("operator config", global_prefrontal_config_path()),
            ("task-output fallback", default_task_output_directory()),
            ("artifacts", crate::artifacts_v2::artifact_store_location()),
            (
                "attachment spool",
                crate::attachments::attachment_spool_location(),
            ),
        ];
        for (resolver, path) in roots {
            assert!(
                path.starts_with(scratch),
                "{resolver} escaped scratch: {}",
                path.display()
            );
        }
    }

    #[test]
    fn review_module_internal_persona_dispatch_uses_its_actual_executor() {
        let runtime = runtime();
        for (role, workload) in [
            ("wake.author", "sidekick.wake"),
            ("athena.panel_member", "athena"),
            ("athena.synthesizer", "athena"),
        ] {
            let _call_pin = crate::sidekick::task_role_pin::CallPinGuard::new(format!(
                "internal-catalog-{role}"
            ));
            let material = runtime
                .resolve_role_material_for_dispatch(
                    role,
                    workload,
                    "openai",
                    "gpt-5",
                    None,
                    &[],
                    runtime.core_ctx.project_root.as_path(),
                    &format!("call:internal-catalog-{role}"),
                    100,
                    90,
                )
                .unwrap_or_else(|error| panic!("{role}: {}", error.message));
            assert!(!material.fixed_prefix().is_empty());
        }
    }

    struct RoomCadenceLifecycleFixture {
        runtime: Arc<ManagerRuntime>,
        member: AgentRow,
        base: i64,
        chair_session: String,
    }

    fn room_cadence_lifecycle_fixture(label: &str) -> RoomCadenceLifecycleFixture {
        use prefrontal_core_store::agent_registry::{
            AgentResidence, CreateAgentRow, ResidenceState,
        };

        let runtime = runtime();
        let base = now_ms();
        let binding = runtime.store.ensure_local_machine_binding().unwrap();
        let create_agent = |name: &str, session: &str, offset: i64| {
            runtime
                .store
                .create_agent_row(&CreateAgentRow {
                    name: name.to_owned(),
                    tag: format!("{label}-{session}"),
                    role: AgentRole::Head,
                    project_id: Some(format!("{label}-{session}-project")),
                    workspace_id: None,
                    persona_ref: None,
                    residence: AgentResidence {
                        machine_id: binding.machine_id.clone(),
                        harness: ResidenceHarness::OpenCode,
                        address_json: format!(
                            r#"{{"server":"room-cadence","session":"{session}","version":1}}"#
                        ),
                        epoch: 0,
                        state: ResidenceState::Live,
                    },
                    created_at_ms: base + offset,
                })
                .unwrap()
        };
        let chair_session = format!("{label}-chair");
        let member_session = format!("{label}-member");
        let chair = create_agent("CHAIR", &chair_session, -20);
        let member = create_agent("MEMBER", &member_session, -19);
        let route = json!({
            "callerDirectory": runtime.core_ctx.project_root.to_string_lossy().into_owned()
        })
        .to_string();

        let invitee = RoomInviteeInput {
            identity: RoomIdentity::new("opencode", &member_session),
            agent_id: Some(member.agent_id.clone()),
            display_name: Some(member.name.clone()),
            role: RoomMemberRole::Member,
            last_route: Some(route.clone()),
        };
        let mut channel = CreateRoomInput::meeting(format!("{label}-fold"), vec![invitee]);
        channel.room_id = Some(format!("{label}-fold-room"));
        channel.mode = RoomKind::Channel;
        channel.join_policy = JoinPolicy::InviteOnly;
        channel.chair_agent_id = Some(chair.agent_id.clone());
        channel.chair_display_name = Some(chair.name.clone());
        channel.chair_last_route = Some(route.clone());
        channel.now = Some(base - 10);
        let chair_identity = RoomIdentity::new("opencode", format!("{label}-chair"));
        prefrontal_core_store::bus_outbox::with_room_caller(&chair_identity, || {
            runtime
                .store
                .create_room_with_events(&chair_identity, &channel)
        })
        .unwrap();
        let post = runtime
            .store
            .post_with_events(
                channel.room_id.as_deref().unwrap(),
                &chair_identity,
                &RoomPostInput {
                    text: "fold before lifecycle wake".to_owned(),
                    reply_to_seq: None,
                    lease_generation: None,
                    send_id: Some(format!("{label}-fold-post")),
                    now: Some(base - 5),
                },
            )
            .unwrap();
        produce_room_posts(&runtime.store, &post.snapshot).unwrap();
        // Group (d): the post commits an inbox fold item, not a live fold.
        assert_eq!(
            runtime
                .store
                .inbox_pending_items(&prefrontal_core_store::inbox::InboxTarget::Head(
                    member.agent_id.clone(),
                ))
                .unwrap()
                .iter()
                .filter(|item| item.family == "room_post")
                .count(),
            1
        );
        RoomCadenceLifecycleFixture {
            runtime,
            member,
            base,
            chair_session,
        }
    }

    #[tokio::test]
    async fn addressed_room_post_claim_carries_its_fold_snapshot() {
        let fixture = room_cadence_lifecycle_fixture("fold-riders");
        let store = &fixture.runtime.store;
        let due = fixture.base + 1_800_000;
        store
            .post_with_events(
                "fold-riders-fold-room",
                &prefrontal_core::rooms::RoomIdentity::new("opencode", &fixture.chair_session),
                &prefrontal_core::rooms::RoomPostInput {
                    text: "@MEMBER flow riders".into(),
                    reply_to_seq: None,
                    lease_generation: None,
                    send_id: Some("fold-riders-post".into()),
                    now: Some(due),
                },
            )
            .unwrap();
        let items = store
            .inbox_pending_items(&prefrontal_core_store::inbox::InboxTarget::Head(
                fixture.member.agent_id.clone(),
            ))
            .unwrap();
        let room: Vec<_> = items
            .iter()
            .filter(|item| item.family == "room_post")
            .collect();
        assert_eq!(room.len(), 1, "the post commits one inbox item");
        assert_eq!(
            room[0].notice.attention,
            cortexkit_role_agent_inbox::post::Attention::Wake
        );
        let claim = store
            .inbox_claim(&prefrontal_core_store::inbox::InboxClaim {
                target: prefrontal_core_store::inbox::InboxTarget::Head(
                    fixture.member.agent_id.clone(),
                ),
                candidate_ids: vec![room[0].item_id.clone()],
                trigger: prefrontal_core_store::inbox::ClaimTrigger::Wake,
                expected_residence_epoch: 0,
                observation: prefrontal_core_store::inbox::ActivityObservation {
                    boot_id: "boot".into(),
                    sequence: 1,
                    idle: true,
                    capabilities: json!({}),
                },
                ride_only_ids: vec![],
                now_ms: due,
            })
            .unwrap();
        let prefrontal_core_store::inbox::ClaimReply::Claimed(claimed) = claim else {
            panic!("the room post item anchors a claim: {claim:?}");
        };
        assert!(
            claimed.folds.iter().any(|fold| !fold.posts.is_empty()),
            "the claim carries the post snapshot"
        );
    }

    #[tokio::test]
    async fn status_refuses_instead_of_reporting_an_empty_finalize_backlog_on_a_read_error() {
        // A completing row that cannot be decoded is not "no rows completing";
        // the collapsed zero certified an empty backlog to health readers.
        let rt = runtime();
        rt.store
            .record_task(
                &RecordTaskInput {
                    background_task_id: "bg_r90".into(),
                    status_snapshot: "running".into(),
                    task_state: Some("completing".into()),
                    ..Default::default()
                },
                1000,
            )
            .unwrap();
        assert_eq!(rt.status().unwrap()["completingAwaitingRecovery"], 1);
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "UPDATE manager_task SET row_version = 'unreadable' WHERE background_task_id = 'bg_r90'",
            [],
        )
        .unwrap();
        assert!(
            rt.store.list_non_terminal_tasks().is_err(),
            "the injected row is unreadable"
        );
        let reply = rt.status();
        conn.execute(
            "UPDATE manager_task SET row_version = 1 WHERE background_task_id = 'bg_r90'",
            [],
        )
        .unwrap();
        assert!(
            reply.is_err(),
            "a task read failure is a status refusal, not a zero backlog"
        );
        assert_eq!(rt.status().unwrap()["completingAwaitingRecovery"], 1);
    }

    #[test]
    fn harness_session_subscription_has_the_shared_display_ring() {
        let runtime = runtime();
        assert_eq!(
            runtime
                .prepare_harness_subscription(&json!({"session_id": "ses_display"}))
                .unwrap(),
            "ses_display"
        );
        assert!(runtime.harness_projection("ses_display").is_some());
    }

    // These Unix spool checks pin directory modes, UID, and chmod behavior.
    #[cfg(unix)]
    #[test]
    fn daemon_spool_is_derived_beside_sqlite_with_private_parents() {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};

        let runtime = runtime();
        let spool = runtime.daemon_spool_root().unwrap();
        let canonical_sqlite = std::fs::canonicalize(&runtime.core_ctx.sqlite_path).unwrap();
        assert_eq!(
            spool,
            canonical_sqlite
                .parent()
                .unwrap()
                .join(".alfonso-controller/campaign-spool")
        );
        let sqlite_uid = std::fs::metadata(&runtime.core_ctx.sqlite_path)
            .unwrap()
            .uid();
        for path in [spool.parent().unwrap(), spool.as_path()] {
            let metadata = std::fs::symlink_metadata(path).unwrap();
            assert!(metadata.is_dir());
            assert!(!metadata.file_type().is_symlink());
            assert_eq!(metadata.uid(), sqlite_uid);
            assert_eq!(metadata.permissions().mode() & 0o777, 0o700);
        }
    }

    #[cfg(unix)]
    fn assert_daemon_spool_symlink_is_untouched(link_controller: bool) {
        use std::os::unix::fs::{symlink, PermissionsExt};

        let runtime = runtime();
        let persistent_parent = runtime.core_ctx.sqlite_path.parent().unwrap();
        let controller = persistent_parent.join(".alfonso-controller");
        let target = persistent_parent.join("symlink-target");
        std::fs::create_dir(&target).unwrap();
        std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o750)).unwrap();
        std::fs::write(target.join("retained"), b"do not alter").unwrap();
        let link = if link_controller {
            controller
        } else {
            std::fs::create_dir(&controller).unwrap();
            controller.join("campaign-spool")
        };
        symlink(&target, &link).unwrap();

        let error = runtime.daemon_spool_root().unwrap_err();
        assert!(error.message.contains(link.to_str().unwrap()));
        assert_eq!(
            std::fs::metadata(&target).unwrap().permissions().mode() & 0o777,
            0o750,
            "refusing a spool symlink must not chmod its target"
        );
        assert_eq!(
            std::fs::read(target.join("retained")).unwrap(),
            b"do not alter"
        );
        assert_eq!(std::fs::read_link(&link).unwrap(), target);
        assert!(!target.join("campaign-spool").exists());
    }

    // The link target's Unix mode must not be changed.
    #[cfg(unix)]
    #[test]
    fn daemon_spool_refuses_symlinked_controller_without_chmod() {
        assert_daemon_spool_symlink_is_untouched(true);
    }

    // The link target's Unix mode must not be changed.
    #[cfg(unix)]
    #[test]
    fn daemon_spool_refuses_symlinked_spool_without_chmod() {
        assert_daemon_spool_symlink_is_untouched(false);
    }

    // Refusing a plain file must leave its Unix mode intact.
    #[cfg(unix)]
    #[test]
    fn daemon_spool_refuses_non_directory_without_chmod() {
        use std::os::unix::fs::PermissionsExt;

        for file_controller in [true, false] {
            let runtime = runtime();
            let controller = runtime
                .core_ctx
                .sqlite_path
                .parent()
                .unwrap()
                .join(".alfonso-controller");
            let file = if file_controller {
                controller
            } else {
                std::fs::create_dir(&controller).unwrap();
                controller.join("campaign-spool")
            };
            std::fs::write(&file, b"not a directory").unwrap();
            std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o640)).unwrap();

            let error = runtime.daemon_spool_root().unwrap_err();
            assert!(error.message.contains(file.to_str().unwrap()));
            assert_eq!(std::fs::read(&file).unwrap(), b"not a directory");
            assert_eq!(
                std::fs::metadata(&file).unwrap().permissions().mode() & 0o777,
                0o640
            );
        }
    }

    #[cfg(unix)]
    fn assert_daemon_spool_inspected_directory_replacement_is_untouched(
        replace_with_symlink: bool,
    ) {
        use std::os::unix::fs::{symlink, PermissionsExt};

        for replace_controller in [true, false] {
            let runtime = runtime();
            // The inspection callback receives paths under the canonical SQLite parent.
            let sqlite = std::fs::canonicalize(&runtime.core_ctx.sqlite_path).unwrap();
            let parent = sqlite.parent().unwrap();
            let controller = parent.join(".alfonso-controller");
            let spool = controller.join("campaign-spool");
            std::fs::create_dir(&controller).unwrap();
            std::fs::create_dir(&spool).unwrap();
            let replaced = if replace_controller {
                &controller
            } else {
                &spool
            };
            std::fs::set_permissions(replaced, std::fs::Permissions::from_mode(0o750)).unwrap();
            let moved = parent.join("inspected-directory");
            let mut replacement_applied = false;

            let result = runtime.daemon_spool_root_with_inspection(|path| {
                if path == replaced {
                    std::fs::rename(path, &moved).unwrap();
                    if replace_with_symlink {
                        // The symlink still resolves to the inspected inode; only no-follow rejects it.
                        symlink(&moved, path).unwrap();
                    } else {
                        std::fs::create_dir(path).unwrap();
                        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o750))
                            .unwrap();
                    }
                    replacement_applied = true;
                }
            });

            assert!(replacement_applied);
            assert!(
                result.is_err(),
                "a replaced spool directory must not be published"
            );
            let untouched = if replace_with_symlink {
                &moved
            } else {
                replaced
            };
            assert_eq!(
                std::fs::metadata(untouched).unwrap().permissions().mode() & 0o777,
                0o750,
                "a replacement must not be chmodded before refusal"
            );
        }
    }

    // A Unix symlink swap must not chmod the inspected inode.
    #[cfg(unix)]
    #[test]
    fn daemon_spool_refuses_symlink_swap_between_inspection_and_chmod() {
        assert_daemon_spool_inspected_directory_replacement_is_untouched(true);
    }

    // A Unix directory swap must not chmod the replacement inode.
    #[cfg(unix)]
    #[test]
    fn daemon_spool_refuses_directory_swap_between_inspection_and_chmod() {
        assert_daemon_spool_inspected_directory_replacement_is_untouched(false);
    }

    // Unix mkdir supplies mode 0700 even under a permissive umask.
    #[cfg(unix)]
    #[test]
    fn daemon_spool_new_directories_are_private_before_chmod() {
        use std::os::unix::fs::MetadataExt;

        struct RestoreUmask(libc::mode_t);
        impl Drop for RestoreUmask {
            fn drop(&mut self) {
                unsafe { libc::umask(self.0) };
            }
        }

        let runtime = runtime();
        // A permissive umask proves that mkdir's mode, not the environment, supplies privacy.
        let _umask = RestoreUmask(unsafe { libc::umask(0) });
        let mut inspected = 0;
        runtime
            .daemon_spool_root_with_inspection(|path| {
                assert_eq!(
                    std::fs::symlink_metadata(path).unwrap().mode() & 0o777,
                    0o700
                );
                inspected += 1;
            })
            .unwrap();
        assert_eq!(inspected, 2);
    }

    #[cfg(unix)]
    fn assert_daemon_spool_initialization_retries(spool_created: bool) {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};

        let runtime = runtime();
        let controller = runtime
            .core_ctx
            .sqlite_path
            .parent()
            .unwrap()
            .join(".alfonso-controller");
        std::fs::create_dir(&controller).unwrap();
        let interrupted = if spool_created {
            std::fs::set_permissions(&controller, std::fs::Permissions::from_mode(0o700)).unwrap();
            let spool = controller.join("campaign-spool");
            std::fs::create_dir(&spool).unwrap();
            spool
        } else {
            controller
        };
        // An older initializer could stop after mkdir with a mode that still needs repair.
        std::fs::set_permissions(&interrupted, std::fs::Permissions::from_mode(0o750)).unwrap();
        let retained = interrupted.join("retained");
        std::fs::write(&retained, b"existing spool data").unwrap();
        let before = std::fs::symlink_metadata(&interrupted).unwrap();

        let spool = runtime.daemon_spool_root().unwrap();
        for path in [spool.parent().unwrap(), spool.as_path()] {
            assert_eq!(
                std::fs::symlink_metadata(path)
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777,
                0o700
            );
        }
        // Retrying after both chmods but before the caller uses the path must be a no-op.
        assert_eq!(runtime.daemon_spool_root().unwrap(), spool);
        let after = std::fs::symlink_metadata(&interrupted).unwrap();
        assert_eq!((after.dev(), after.ino()), (before.dev(), before.ino()));
        assert_eq!(std::fs::read(&retained).unwrap(), b"existing spool data");
        assert_eq!(
            std::fs::read_dir(&interrupted).unwrap().count(),
            if spool_created { 1 } else { 2 }
        );
    }

    // Unix chmod repairs an existing controller without replacing its inode.
    #[cfg(unix)]
    #[test]
    fn daemon_spool_retries_after_controller_creation_before_chmod() {
        assert_daemon_spool_initialization_retries(false);
    }

    // Unix chmod repairs an existing spool without replacing its inode.
    #[cfg(unix)]
    #[test]
    fn daemon_spool_retries_after_spool_creation_before_chmod() {
        assert_daemon_spool_initialization_retries(true);
    }

    /// A route the old seed catalog carries but the live catalog has retired.
    const FROZEN_ONLY_ROUTE: &str = "opencode-go/glm-5.2";
    /// A route the live catalog serves that the seed catalog never carried.
    const LIVE_ONLY_ROUTE: &str = "openai/gpt-6-luna";
    /// A route both lists carry, so an alternate selection has somewhere to go.
    const SHARED_ROUTE: &str = "openai/gpt-5.6-luna";

    /// Stands in for routing's `route.select` contract on availability: a
    /// selection naming substrate Broca is judged against Broca's current reach
    /// and ignores any caller list, any other selection is judged against the
    /// list it carries, and an empty candidate set has no route. Among the
    /// candidates the first entry of `preference` wins, so the frozen-only route
    /// wins whenever a selection is judged against the seed catalog.
    struct SubstrateReachRouter {
        preference: Vec<&'static str>,
        broca_reach: Vec<&'static str>,
        inputs: Mutex<Vec<RouteSelectInput>>,
        winners: Mutex<Vec<String>>,
    }

    impl SubstrateReachRouter {
        fn new() -> Self {
            Self {
                preference: vec![FROZEN_ONLY_ROUTE, LIVE_ONLY_ROUTE, SHARED_ROUTE],
                broca_reach: vec![LIVE_ONLY_ROUTE, SHARED_ROUTE],
                inputs: Mutex::new(Vec::new()),
                winners: Mutex::new(Vec::new()),
            }
        }

        fn assert_routed_on_the_live_list(&self, call_site: &str) {
            let winners = self.winners.lock().unwrap();
            assert_eq!(
                winners.first().map(String::as_str),
                Some(LIVE_ONLY_ROUTE),
                "{call_site}: a route only the live list carries wins"
            );
            assert!(
                !winners.iter().any(|winner| winner == FROZEN_ONLY_ROUTE),
                "{call_site}: a route only the frozen list carries never wins: {winners:?}"
            );
            let inputs = self.inputs.lock().unwrap();
            for input in inputs.iter() {
                assert_eq!(
                    input.consumer.as_deref(),
                    Some(prefrontal_core::module_name!(".wake")),
                    "{call_site} names the routing declaration that selects its runner"
                );
                assert!(input.substrate.is_none());
                assert!(
                    input.available_models.is_empty(),
                    "{call_site} carries no list of its own: {:?}",
                    input.available_models
                );
            }
        }
    }

    impl RouteCooldownRecorder for SubstrateReachRouter {
        fn record_cooldown<'a>(
            &'a self,
            _update: crate::routing_cooldown::RouteCooldownUpdate,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), String>> + Send + 'a>>
        {
            Box::pin(async { Ok(()) })
        }

        fn select_route<'a>(
            &'a self,
            input: RouteSelectInput,
        ) -> std::pin::Pin<
            Box<
                dyn std::future::Future<
                        Output = Result<crate::routing_cooldown::RouteSelectResult, String>,
                    > + Send
                    + 'a,
            >,
        > {
            Box::pin(async move {
                let candidates: Vec<String> =
                    if input.consumer.as_deref() == Some(prefrontal_core::module_name!(".wake")) {
                        self.broca_reach.iter().map(|key| key.to_string()).collect()
                    } else {
                        input.available_models.clone()
                    };
                let winner = self
                    .preference
                    .iter()
                    .find(|key| {
                        candidates.iter().any(|candidate| candidate == *key)
                            && !input
                                .exclude_route_keys
                                .iter()
                                .any(|excluded| excluded == *key)
                    })
                    .map(|key| key.to_string());
                self.inputs.lock().unwrap().push(input);
                let winner = winner.ok_or_else(|| "no_available_model".to_string())?;
                self.winners.lock().unwrap().push(winner.clone());
                let (provider, model) = winner.split_once('/').unwrap();
                Ok(crate::routing_cooldown::RouteSelectResult {
                    decision_surface: crate::routing_cooldown::DecisionSurface::Legacy,
                    decision_id: format!("dec-{winner}"),
                    selected: SelectedRoute {
                        model: json!({ "providerID": provider, "modelID": model }),
                        route_key: winner.clone(),
                        capacity_key: provider.to_string(),
                        prompt_params: json!({}),
                    },
                })
            })
        }
    }

    #[test]
    fn the_reach_fixture_separates_the_frozen_seed_catalog_from_the_live_one() {
        // The fixture's premise, checked against the seed catalog core used to
        // copy: the frozen-only route is in it and the live-only route is not.
        // Source: Striatum crates/prefrontal-routing-core/src/model_facts_seed.json at d69fe63.
        let seed: Vec<Value> = serde_json::from_str(include_str!(
            "../fixtures/routing-wire/model_facts_seed.json"
        ))
        .unwrap();
        let seed_keys: BTreeSet<String> = seed
            .iter()
            .filter_map(|fact| {
                Some(format!(
                    "{}/{}",
                    fact.get("providerID")?.as_str()?,
                    fact.get("modelID")?.as_str()?
                ))
            })
            .collect();
        assert!(seed_keys.contains(FROZEN_ONLY_ROUTE));
        assert!(seed_keys.contains(SHARED_ROUTE));
        assert!(!seed_keys.contains(LIVE_ONLY_ROUTE));
    }

    fn seed_wake_author_board(rt: &ManagerRuntime, session: &str, send_id: String) {
        use prefrontal_core::rooms::{BoardPostInput, BoardWriteLane, RoomIdentity};
        let owner = RoomIdentity::new("opencode", session);
        rt.store
            .seed_board_agent_for_tests(
                session,
                &owner,
                prefrontal_core_store::agent_registry::AgentRole::Head,
            )
            .unwrap();
        rt.store
            .board_owner_post(
                &owner,
                &BoardPostInput {
                    lane: BoardWriteLane::Status,
                    block_type: Some("status".into()),
                    rev: None,
                    props: Some(json!({"text":"primary"})),
                    text: None,
                    block_id: Some("status.main".into()),
                    send_id,
                    now: Some(1_000),
                },
            )
            .unwrap();
    }

    #[tokio::test]
    async fn wake_author_routes_on_brocas_live_reach() {
        let router = Arc::new(SubstrateReachRouter::new());
        let rt =
            runtime_with_cooldown_recorder(Arc::clone(&router) as Arc<dyn RouteCooldownRecorder>);
        let session = "ses_wake_author_reach";
        seed_wake_author_board(&rt, session, format!("seed-{session}")); // No Broca is reachable from a test runtime, so authoring itself fails
                                                                         // after the route is chosen; the selection is what this measures.
        let _ = rt
            .wake_author_op(json!({
                "prose": "remind me every morning to check the build",
                "callerSession": session,
            }))
            .await;
        router.assert_routed_on_the_live_list("wake.author");
    }

    /// The wake author's oneshot selection goes out as a routing/v1
    /// `route.select` for consumer `core`.
    #[tokio::test]
    async fn wake_author_selection_goes_out_as_v1() {
        let router = Arc::new(SubstrateReachRouter::new());
        let rt =
            runtime_with_cooldown_recorder(Arc::clone(&router) as Arc<dyn RouteCooldownRecorder>);
        let session = "ses_wake_author_v1";
        let project = rt.core_ctx.project_root.join("wake-project");
        std::fs::create_dir_all(&project).unwrap();
        seed_wake_author_board(&rt, session, format!("seed-{session}"));
        let _ = rt
            .wake_author_op(json!({
                "prose": "remind me every morning to check the build",
                "callerSession": session,
                "callerDirectory": project,
            }))
            .await;
        let inputs = router.inputs.lock().unwrap();
        assert!(!inputs.is_empty(), "the wake author selected a route");
        crate::routing_cooldown::assert_goes_out_as_v1(
            &inputs[0],
            prefrontal_core::module_name!(".wake"),
        );
        assert_eq!(inputs[0].project_root.as_deref(), project.to_str());
    }

    #[tokio::test(start_paused = true)]
    async fn concurrency_full_wake_author_waits_to_its_call_budget_then_reports_wait_cap() {
        let (routing, link) = crate::routing_cooldown::concurrency_full_tests::recorder();
        let rt = runtime_with_cooldown_recorder(routing);
        let session = "ses-concurrency-wake";
        seed_wake_author_board(&rt, session, "seed-concurrency-wake".into());
        let started = tokio::time::Instant::now();
        let error = rt
            .wake_author_op(
                json!({"prose":"remind me to check the build", "callerSession":session}),
            )
            .await
            .unwrap_err();
        assert_eq!(error.message, "concurrency_full: routing wait cap reached");
        assert_ne!(error.code, "wake_author_failed");
        assert!(started.elapsed() >= Duration::from_secs(120));
        assert!(!link.calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn wake_author_reports_the_selected_route_after_model_failure() {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        *recorder.select_result.lock().unwrap() =
            Some(Ok(crate::routing_cooldown::RouteSelectResult {
                decision_surface: crate::routing_cooldown::DecisionSurface::Legacy,
                decision_id: "dec-wake-author".to_string(),
                selected: SelectedRoute {
                    model: json!({ "provider": "openai", "model": "gpt-5.4" }),
                    route_key: "openai/gpt-5.4".to_string(),
                    capacity_key: "openai".to_string(),
                    prompt_params: json!({}),
                },
            }));
        let rt = runtime_with_cooldown_recorder(recorder.clone());
        let session = "ses_wake_author_outcome";
        seed_wake_author_board(&rt, session, format!("seed-{session}"));
        let reply = rt
            .wake_author_op(json!({
                "prose": "remind me every morning to check the build",
                "callerSession": session,
            }))
            .await;
        assert!(reply.is_err(), "the test runtime has no Broca runner");

        let outcomes = recorder.outcome_calls.lock().unwrap();
        assert_eq!(outcomes.len(), 1, "the selected decision is reported once");
        assert_eq!(outcomes[0].0, "dec-wake-author");
        assert_eq!(outcomes[0].1, RouteOutcome::Error);
        assert!(outcomes[0]
            .2
            .as_deref()
            .is_some_and(|error| !error.is_empty()));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn persona_family_resolution_prefers_routing_and_preserves_transport_fallbacks() {
        fn params(family: &str) -> Value {
            json!({
                "context": {
                    "model": {
                        "provider": "broca",
                        "id": "claude-fable-5-1",
                        "family": family,
                    }
                }
            })
        }

        fn render(decision: &crate::persona::ops::ResolvedModelFamily) -> String {
            let mut bundle = crate::persona::TemplateBundle::default();
            bundle.entry = "main".to_string();
            bundle.sources.insert(
                "main".to_string(),
                "{% if model.family == \"claude\" %}claude-arm{% else %}else-arm{% endif %}"
                    .to_string(),
            );
            bundle
                .render(&json!({ "model": { "family": decision.family } }))
                .unwrap()
        }

        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        *recorder
            .model_fact_result
            .lock()
            .expect("model fact result poisoned") = Ok(RouteModelFact {
            context_window: None,
            known: true,
            supports_vision: None,
            family: Some("claude".to_string()),
            family_source: Some("rule".to_string()),
            max_output_tokens: None,
        });
        let runtime =
            runtime_with_cooldown_recorder(Arc::clone(&recorder) as Arc<dyn RouteCooldownRecorder>);
        let routed = runtime.resolve_persona_runtime_facts(&params("unknown"), Some("session-a"));
        let routed = routed.model_family.as_ref().unwrap();
        assert_eq!(render(routed), "claude-arm");
        assert_eq!(routed.source, "rule");

        // Each phase below changes routing's answer for the same model, so the
        // shared model-fact cache is emptied first; otherwise the phase would
        // read the previous phase's cached fact instead of routing's new answer.
        runtime.model_fact_cache.lock().unwrap().clear();
        *recorder
            .model_fact_result
            .lock()
            .expect("model fact result poisoned") = Ok(RouteModelFact {
            context_window: None,
            known: false,
            supports_vision: None,
            family: None,
            family_source: None,
            max_output_tokens: None,
        });
        let absent = runtime.resolve_persona_runtime_facts(&params("claude"), Some("session-b"));
        let absent = absent.model_family.as_ref().unwrap();
        assert_eq!(render(absent), "claude-arm");
        assert_eq!(absent.source, "hint");

        runtime.model_fact_cache.lock().unwrap().clear();
        *recorder
            .model_fact_result
            .lock()
            .expect("model fact result poisoned") = Err("routing unavailable".to_string());
        let unreachable =
            runtime.resolve_persona_runtime_facts(&params("unknown"), Some("session-c"));
        assert_eq!(
            render(unreachable.model_family.as_ref().unwrap()),
            "else-arm"
        );
        let _ = runtime.resolve_persona_runtime_facts(&params("unknown"), Some("session-c"));
        assert_eq!(
            runtime
                .persona
                .persona_family_fallback_sessions_for_tests()
                .lock()
                .expect("persona family fallback lock poisoned")
                .iter()
                .filter(|session| session.as_str() == "session-c")
                .count(),
            1,
            "a transport fallback is logged once per session"
        );
    }

    /// Persona dispatch and the wire handler's awaited lookup share one cached
    /// routing fact per provider/model.
    #[tokio::test(flavor = "multi_thread")]
    async fn persona_family_reads_share_one_cached_model_fact() {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        *recorder.model_fact_result.lock().unwrap() = Ok(RouteModelFact {
            context_window: None,
            known: true,
            supports_vision: Some(true),
            family: Some("claude".to_string()),
            family_source: Some("rule".to_string()),
            max_output_tokens: None,
        });
        let runtime =
            runtime_with_cooldown_recorder(Arc::clone(&recorder) as Arc<dyn RouteCooldownRecorder>);
        let params = json!({
            "context": { "model": { "provider": "broca", "id": "claude-fable-5-1" } }
        });

        let awaited = runtime
            .resolve_persona_runtime_facts_async(&params, Some("session-a"))
            .await;
        let blocking = runtime.resolve_persona_runtime_facts(&params, Some("session-a"));
        let dispatched = runtime.dispatch_persona(
            crate::persona::wire::OP_CHECK,
            params.clone(),
            Some("session-a"),
        );
        let expected = Some(crate::persona::ops::ResolvedModelFamily {
            family: "claude".to_string(),
            source: "rule".to_string(),
        });
        assert_eq!(awaited.model_family, expected);
        assert_eq!(blocking.model_family, expected);
        assert!(
            dispatched.is_object(),
            "persona.check replied: {dispatched}"
        );
        assert_eq!(
            recorder.model_fact_calls.lock().unwrap().as_slice(),
            &[("broca".to_string(), "claude-fable-5-1".to_string())],
            "one routing lookup serves every persona read of the model"
        );
    }

    /// A failed routing lookup is not cached as a fact: the next persona read
    /// asks routing again and picks up its recovered answer.
    #[tokio::test(flavor = "multi_thread")]
    async fn persona_family_lookup_failure_is_not_cached() {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let runtime =
            runtime_with_cooldown_recorder(Arc::clone(&recorder) as Arc<dyn RouteCooldownRecorder>);
        let params = json!({
            "context": { "model": { "provider": "broca", "id": "claude-fable-5-1" } }
        });

        let failed = runtime
            .resolve_persona_runtime_facts_async(&params, Some("session-a"))
            .await;
        assert_eq!(failed.model_family.unwrap().source, "hint");

        *recorder.model_fact_result.lock().unwrap() = Ok(RouteModelFact {
            context_window: None,
            known: true,
            supports_vision: None,
            family: Some("claude".to_string()),
            family_source: Some("rule".to_string()),
            max_output_tokens: None,
        });
        let recovered = runtime.resolve_persona_runtime_facts(&params, Some("session-a"));
        assert_eq!(
            recovered.model_family.unwrap(),
            crate::persona::ops::ResolvedModelFamily {
                family: "claude".to_string(),
                source: "rule".to_string(),
            }
        );
        assert_eq!(recorder.model_fact_calls.lock().unwrap().len(), 2);
    }

    /// `ManagerRuntime::handles` claims every persona wire op, so generic
    /// dispatch must answer each one, without a transport identity, with the
    /// persona `unauthenticated` envelope rather than an `unknown` op error.
    #[tokio::test(flavor = "multi_thread")]
    async fn direct_dispatch_rejects_every_persona_wire_op_as_unauthenticated() {
        let runtime =
            runtime_with_cooldown_recorder(Arc::new(FakeRouteCooldownRecorder::default()));
        let operations = crate::persona::wire::advertised_operations();
        assert_eq!(operations.len(), 5);
        for operation in operations {
            let op = operation.name.as_str();
            assert!(ManagerRuntime::handles(op), "{op} is claimed");
            let reply = runtime
                .dispatch(op, json!({}))
                .await
                .unwrap_or_else(|error| panic!("{op} direct dispatch failed: {error:?}"));
            assert_eq!(
                reply["error"]["code"],
                crate::persona::wire::codes::UNAUTHENTICATED,
                "{op}: {reply}"
            );
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn persona_module_catalog_is_empty_until_fetched_and_tracks_generation() {
        fn render(modules: BTreeMap<String, bool>) -> String {
            let mut bundle = crate::persona::TemplateBundle::default();
            bundle.entry = "main".to_string();
            bundle.sources.insert(
                "main".to_string(),
                "{% if modules.aft %}aft-arm{% else %}else-arm{% endif %}".to_string(),
            );
            bundle.render(&json!({ "modules": modules })).unwrap()
        }

        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let runtime =
            runtime_with_cooldown_recorder(Arc::clone(&recorder) as Arc<dyn RouteCooldownRecorder>);
        assert_eq!(render(runtime.persona.persona_module_facts()), "else-arm");
        assert_eq!(
            runtime
                .persona
                .persona_module_catalog_for_tests()
                .lock()
                .expect("persona module catalog lock poisoned")
                .generation,
            None,
            "before catalog.list succeeds the module map is honestly empty"
        );

        *recorder
            .module_catalog_result
            .lock()
            .expect("module catalog result poisoned") = Ok(RouteModuleCatalog {
            generation: 7,
            module_ids: vec!["aft".to_string(), "entorhinal".to_string()],
        });
        runtime.refresh_persona_module_catalog().await;
        assert_eq!(render(runtime.persona.persona_module_facts()), "aft-arm");

        *recorder
            .module_catalog_result
            .lock()
            .expect("module catalog result poisoned") = Ok(RouteModuleCatalog {
            generation: 8,
            module_ids: vec!["entorhinal".to_string()],
        });
        runtime.refresh_persona_module_catalog().await;
        assert_eq!(render(runtime.persona.persona_module_facts()), "else-arm");

        assert!(runtime
            .persona
            .record_persona_module_catalog(Err("daemon unavailable".to_string())));
        assert!(!runtime
            .persona
            .record_persona_module_catalog(Err("daemon unavailable".to_string())));
        assert_eq!(render(runtime.persona.persona_module_facts()), "else-arm");
        assert!(runtime
            .persona
            .record_persona_module_catalog(Ok(RouteModuleCatalog {
                generation: 9,
                module_ids: vec!["entorhinal".to_string()],
            })));
        assert_eq!(recorder.module_catalog_calls.load(Ordering::Relaxed), 2);
    }

    pub(crate) fn runtime_with_cooldown_recorder(
        recorder: Arc<dyn RouteCooldownRecorder>,
    ) -> Arc<ManagerRuntime> {
        let scratch = prefrontal_test_support::ScratchDir::new("mgr-cd");
        let dir = scratch.path().to_path_buf();
        let desc = dev_descriptor(
            "alfonso-mgr-cooldown-test",
            dir.join("store.db").to_string_lossy().to_string(),
        );
        let store = Arc::new(
            prefrontal_core_store::open_migrated_for_tests(&desc)
                .expect("open store")
                .with_test_scratch(scratch),
        );
        let runtime = Arc::new(ManagerRuntime::new_with_cooldown_for_tests(
            store,
            dir.join("conn.json"),
            dir.join("store.db"),
            dir,
            recorder,
        ));
        runtime.core_ctx.projects_consumer.store(Arc::new(
            crate::task_lifecycle::launch_admission::tests::SingleRootAuthority,
        ));
        runtime
    }

    /// A runtime whose routing seats `members` (route key, context window) on every
    /// panel selection and describes each by its own catalog fact, so a consult can
    /// select its panel and size its evidence package without a routing module.
    pub(crate) fn runtime_with_seated_panel(
        members: &[(&str, Option<u64>)],
    ) -> (Arc<ManagerRuntime>, Arc<FakeRouteCooldownRecorder>) {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        *recorder.panel_select_result.lock().unwrap() =
            Some(Ok(crate::routing_cooldown::RouteSelectPanelResult {
                members: members
                    .iter()
                    .map(|(route_key, context_window)| PanelMember {
                        seat_variant: None,
                        route_key: (*route_key).to_string(),
                        prompt_params: json!({}),
                        family: None,
                        temperature: None,
                        max_output_tokens: Some(64_000),
                        context_window: *context_window,
                    })
                    .collect(),
                runner_up: Vec::new(),
                shortfall: None,
                policy: None,
                decision_id: "dec-test-panel".to_string(),
            }));
        {
            let mut facts = recorder.model_facts_by_route.lock().unwrap();
            for (route_key, context_window) in members {
                facts.insert(
                    (*route_key).to_string(),
                    RouteModelFact {
                        known: true,
                        supports_vision: None,
                        family: None,
                        family_source: None,
                        max_output_tokens: Some(64_000),
                        context_window: *context_window,
                    },
                );
            }
        }
        let runtime = runtime_with_cooldown_recorder(recorder.clone());
        let worktree_root = runtime.core_ctx.project_root.join("worktrees");
        std::fs::create_dir_all(&worktree_root).unwrap();
        runtime.core_ctx.worktrees.lock().unwrap().root =
            Some(worktree_root.to_string_lossy().into_owned());
        (runtime, recorder)
    }

    /// A fake projects consumer used by tests for project identity, provider liveness,
    /// and provider-stamping behavior. It records every authority entry point so
    /// read-only projections can prove
    /// that they did not derive an identity from retained origin metadata.
    #[derive(Clone)]
    pub(crate) struct FakeProjectsConsumer {
        pub(crate) enumerate_calls: Arc<std::sync::atomic::AtomicUsize>,
        pub(crate) resolve_calls: Arc<Mutex<Vec<String>>>,
        pub(crate) resolve_result: Arc<Mutex<Option<ProjectsResolveResult>>>,
        pub(crate) enumerate_result: Arc<
            Mutex<
                Result<
                    crate::projects_consumer::ProjectsEnumerateResult,
                    crate::projects_consumer::UnavailableCause,
                >,
            >,
        >,
        pub(super) stamp_calls: Arc<Mutex<Vec<PathBuf>>>,
        pub(super) stamp_result: Arc<Mutex<ProjectStampOutcome>>,
        /// When set, each stamp signals the first `Notify` and waits on the second before
        /// answering, so a test can act while a registration is stamping.
        pub(super) stamp_gate: Arc<Mutex<Option<(Arc<Notify>, Arc<Notify>)>>>,
        pub(crate) hang_resolve: Arc<AtomicBool>,
        pub(super) connected: Arc<AtomicBool>,
        /// Every revalidation request: the stored id and the origin it names.
        pub(super) revalidate_calls: Arc<Mutex<Vec<(String, Option<PathBuf>)>>>,
        /// The answer to every revalidation request.
        pub(super) revalidate_result:
            Arc<Mutex<crate::projects_consumer::ProjectRevalidationOutcome>>,
    }

    impl Default for FakeProjectsConsumer {
        fn default() -> Self {
            Self {
                enumerate_calls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                resolve_calls: Arc::new(Mutex::new(Vec::new())),
                resolve_result: Arc::new(Mutex::new(None)),
                enumerate_result: Arc::new(Mutex::new(Err(
                    crate::projects_consumer::UnavailableCause::TargetUnavailable,
                ))),
                stamp_calls: Arc::new(Mutex::new(Vec::new())),
                stamp_result: Arc::new(Mutex::new(ProjectStampOutcome::Disabled {
                    project_id: "fake-project".to_string(),
                })),
                stamp_gate: Arc::new(Mutex::new(None)),
                hang_resolve: Arc::new(AtomicBool::new(false)),
                connected: Arc::new(AtomicBool::new(true)),
                revalidate_calls: Arc::new(Mutex::new(Vec::new())),
                revalidate_result: Arc::new(Mutex::new(
                    crate::projects_consumer::ProjectRevalidationOutcome::Disabled,
                )),
            }
        }
    }

    impl crate::projects_consumer::ProjectsConsumer for FakeProjectsConsumer {
        fn enumerate<'a>(
            &'a self,
        ) -> std::pin::Pin<
            Box<
                dyn std::future::Future<
                        Output = Result<
                            crate::projects_consumer::ProjectsEnumerateResult,
                            crate::projects_consumer::UnavailableCause,
                        >,
                    > + Send
                    + 'a,
            >,
        > {
            self.enumerate_calls.fetch_add(1, Ordering::SeqCst);
            let result = Arc::clone(&self.enumerate_result);
            Box::pin(async move { result.lock().expect("enumerate result poisoned").clone() })
        }

        fn resolve<'a>(
            &'a self,
            canonical_root: &'a str,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Option<ProjectsResolveResult>> + Send + 'a>,
        > {
            let calls = Arc::clone(&self.resolve_calls);
            let result = Arc::clone(&self.resolve_result);
            let hang = Arc::clone(&self.hang_resolve);
            let root = canonical_root.to_string();
            Box::pin(async move {
                calls.lock().expect("resolve calls poisoned").push(root);
                if hang.load(std::sync::atomic::Ordering::Relaxed) {
                    // Simulate a hanging consumer: sleep past the 3s budget.
                    tokio::time::sleep(Duration::from_secs(10)).await;
                    return None;
                }
                result.lock().expect("resolve result poisoned").clone()
            })
        }

        fn stamp_project_id<'a>(
            &'a self,
            input_path: &'a Path,
            _deadline: &'a crate::projects_consumer::ProjectDeadlineContext,
        ) -> std::pin::Pin<
            Box<
                dyn std::future::Future<Output = Result<ProjectStampOutcome, ProjectStampError>>
                    + Send
                    + 'a,
            >,
        > {
            let calls = Arc::clone(&self.stamp_calls);
            let outcome = self
                .stamp_result
                .lock()
                .expect("stamp result poisoned")
                .clone();
            let path = input_path.to_path_buf();
            let gate = self.stamp_gate.lock().expect("stamp gate poisoned").clone();
            Box::pin(async move {
                calls.lock().expect("stamp calls poisoned").push(path);
                if let Some((entered, release)) = gate {
                    entered.notify_one();
                    release.notified().await;
                }
                Ok(outcome)
            })
        }

        fn revalidate_project_id<'a>(
            &'a self,
            stored_project_id: &'a str,
            origin: Option<&'a Path>,
            _deadline: &'a crate::projects_consumer::ProjectDeadlineContext,
        ) -> std::pin::Pin<
            Box<
                dyn std::future::Future<
                        Output = crate::projects_consumer::ProjectRevalidationOutcome,
                    > + Send
                    + 'a,
            >,
        > {
            self.revalidate_calls
                .lock()
                .expect("revalidate calls poisoned")
                .push((stored_project_id.to_string(), origin.map(Path::to_path_buf)));
            let outcome = self
                .revalidate_result
                .lock()
                .expect("revalidate result poisoned")
                .clone();
            Box::pin(async move { outcome })
        }

        fn is_connected(&self) -> bool {
            self.connected.load(std::sync::atomic::Ordering::Relaxed)
        }
    }

    /// Build a runtime with a fake projects consumer injected (test seam).
    pub(crate) fn runtime_with_projects_consumer(
        consumer: Arc<FakeProjectsConsumer>,
    ) -> Arc<ManagerRuntime> {
        let scratch = prefrontal_test_support::ScratchDir::new("alfonso-mgr-projects");
        let dir = scratch.path().to_path_buf();
        let desc = dev_descriptor(
            "alfonso-mgr-projects-test",
            dir.join("store.db").to_string_lossy().to_string(),
        );
        let store = Arc::new(
            prefrontal_core_store::open_migrated_for_tests(&desc)
                .expect("open store")
                .with_test_scratch(scratch),
        );
        let consumer_dyn: Arc<dyn crate::projects_consumer::ProjectsConsumer> = consumer;
        let emitter = Arc::new(
            crate::projects_consumer::SessionLivenessEmitter::new()
                .with_residence_store(Arc::clone(&store)),
        );
        Arc::new(
            ManagerRuntime::new_with_consumers(
                store,
                dir.join("conn.json"),
                dir.join("store.db"),
                dir,
                Arc::new(FakeRouteCooldownRecorder::default()),
                SharedProjectsConsumer::new(consumer_dyn),
                Arc::new(Mutex::new(emitter)),
                Arc::new(Mutex::new(
                    crate::projects_consumer::ProjectsRegistryConfig::default(),
                )),
            )
            .fenced_for_tests(),
        )
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn delivery_and_room_post_hot_paths_do_not_call_identity_or_project_routes() {
        let projects = Arc::new(FakeProjectsConsumer::default());
        let rt = runtime_with_projects_consumer(projects.clone());
        crate::identity_test_support::await_first_identity_import(&rt.store);
        let wire: Value =
            serde_json::from_str(include_str!("../tests/fixtures/agent-identity/wire.json"))
                .unwrap();
        let snapshot = serde_json::from_value(wire["snapshot"].clone()).unwrap();
        let epoch = rt.store.begin_agent_identity_sync("outage").unwrap();
        rt.store
            .replace_agent_identity_snapshot(&snapshot, epoch, 2)
            .unwrap();
        rt.activate_agent_identity_replica().unwrap();
        // The projects route is unavailable and there is no identity connector
        // in request dispatch. Delivery must still use the committed replica.
        let delivery=rt.dispatch_agent_registry(crate::agent_registry_ops::OP_DELIVER,json!({"agent_id":"agent_00000001","delivery_id":"outage-peer","body":{"text":"peer during registry outage"},"urgency":"normal"})).await.unwrap();
        assert_eq!(delivery["disposition"], "queued");
        let chair = RoomIdentity::new("opencode", "outage-chair");
        let mut input = CreateRoomInput::meeting("outage room", vec![]);
        input.mode = RoomKind::Channel;
        input.room_id = Some("outage-room".into());
        input.now = Some(now_ms());
        rt.store.create_room_with_events(&chair, &input).unwrap();
        let post = rt
            .store
            .post_with_events(
                "outage-room",
                &chair,
                &RoomPostInput {
                    text: "room during registry outage".into(),
                    reply_to_seq: None,
                    lease_generation: None,
                    send_id: Some("outage-post".into()),
                    now: Some(now_ms()),
                },
            )
            .unwrap();
        rt.process_room_delivery(None, "outage-room".into(), post.snapshot, post.events)
            .await
            .unwrap();
        assert_eq!(
            projects.enumerate_calls.load(Ordering::SeqCst),
            0,
            "hot paths must not enumerate upstream"
        );
        assert!(projects.resolve_calls.lock().unwrap().is_empty());
        assert!(projects.stamp_calls.lock().unwrap().is_empty());
    }

    /// A runtime past the directory-to-project cutover holding one task whose
    /// parent project id is provisional, stamped from `/stamped/parent`.
    fn runtime_with_provisional_parent(
        consumer: &Arc<FakeProjectsConsumer>,
    ) -> Arc<ManagerRuntime> {
        let rt = runtime_with_projects_consumer(Arc::clone(consumer));

        rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
            .unwrap()
            .execute(
                "INSERT INTO manager_task(background_task_id, status_snapshot, time_created,
                   time_updated, parent_origin_dir, parent_project_id,
                   parent_project_id_provisional, parent_project_id_provisional_since)
                 VALUES ('bg_provisional', 'completed', 1, 1, '/stamped/parent',
                   'pj-implicit1-parent', 1, 5)",
                [],
            )
            .unwrap();
        rt
    }

    fn provisional_parent_state(rt: &ManagerRuntime) -> (String, i64, Option<i64>) {
        rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
            .unwrap()
            .query_row(
                "SELECT parent_project_id, parent_project_id_provisional,
                        parent_project_id_provisional_since
                 FROM manager_task WHERE background_task_id = 'bg_provisional'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap()
    }

    /// The recovery cadence drives provisional-id revalidation: a registry
    /// answering the same implicit id for the stored origin clears the flag in
    /// the store and keeps the id.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn recovery_cadence_clears_a_provisional_id_the_registry_confirms() {
        let consumer = Arc::new(FakeProjectsConsumer::default());
        *consumer.revalidate_result.lock().unwrap() =
            crate::projects_consumer::ProjectRevalidationOutcome::Confirmed {
                project_id: "pj-implicit1-parent".to_string(),
                via: crate::projects_consumer::ProjectResolveVia::Implicit,
            };
        let runtime = runtime_with_provisional_parent(&consumer);
        runtime
            .recovery_cadence_probe
            .cadence_ms
            .store(50, Ordering::SeqCst);
        let recovery = runtime.spawn_recovery_cadence();

        let give_up = std::time::Instant::now() + std::time::Duration::from_secs(20);
        while provisional_parent_state(&runtime).1 == 1 && std::time::Instant::now() < give_up {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        recovery.abort();

        assert_eq!(
            provisional_parent_state(&runtime),
            ("pj-implicit1-parent".to_string(), 0, None),
            "the confirmed row is no longer provisional and keeps its id"
        );
        assert_eq!(
            consumer.revalidate_calls.lock().unwrap().first(),
            Some(&(
                "pj-implicit1-parent".to_string(),
                Some(PathBuf::from("/stamped/parent"))
            )),
            "the registry was asked about the row's stored origin"
        );
    }

    /// A gone origin leaves the row provisional and untouched, and the row is
    /// not asked about again on the following passes.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn recovery_cadence_leaves_a_gone_origin_provisional_and_does_not_reask() {
        let consumer = Arc::new(FakeProjectsConsumer::default());
        *consumer.revalidate_result.lock().unwrap() =
            crate::projects_consumer::ProjectRevalidationOutcome::OriginGone;
        let runtime = runtime_with_provisional_parent(&consumer);
        let probe = Arc::clone(&runtime.recovery_cadence_probe);
        probe.cadence_ms.store(50, Ordering::SeqCst);
        let recovery = runtime.spawn_recovery_cadence();

        let give_up = std::time::Instant::now() + std::time::Duration::from_secs(20);
        while consumer.revalidate_calls.lock().unwrap().is_empty()
            && std::time::Instant::now() < give_up
        {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        // Let several more full cadence passes run.
        let ticks_before = probe.reconcile_ticks.load(Ordering::SeqCst);
        while probe.reconcile_ticks.load(Ordering::SeqCst) < ticks_before + 5
            && std::time::Instant::now() < give_up
        {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        recovery.abort();

        assert!(
            probe.reconcile_ticks.load(Ordering::SeqCst) >= ticks_before + 5,
            "the cadence kept running full passes"
        );
        assert_eq!(
            consumer.revalidate_calls.lock().unwrap().len(),
            1,
            "a gone origin is asked about once, not on every pass"
        );
        assert_eq!(
            provisional_parent_state(&runtime),
            ("pj-implicit1-parent".to_string(), 1, Some(5)),
            "the row stays provisional and unchanged"
        );
    }

    #[tokio::test]
    async fn peer_quiet_map_prunes_even_when_delivery_loop_is_disabled() {
        use crate::inbox_service::{PeerQuietEntry, QUIET_ENTRY_TTL_MS};

        let rt = runtime();
        assert!(!rt.silence_loops_enabled());
        let peer_quiet_since = rt.inbox.peer_quiet_since_for_tests();
        peer_quiet_since.lock().unwrap().insert(
            ("provider".to_string(), "session".to_string()),
            PeerQuietEntry { observed_at_ms: 0 },
        );

        rt.inbox.prune_peer_quiet_entries(QUIET_ENTRY_TTL_MS + 1);

        assert!(peer_quiet_since.lock().unwrap().is_empty());
    }

    #[test]
    fn peer_digest_identity_hashes_complete_sorted_membership() {
        fn message(id: &str) -> PeerMessageRecord {
            PeerMessageRecord {
                reply_to_pmid: None,
                one_way: false,
                id: id.to_string(),
                from_name: "from".to_string(),
                from_session_id: "ses_from".to_string(),
                from_harness: "opencode".to_string(),
                to_name: "to".to_string(),
                to_session_id: "ses_to".to_string(),
                to_harness: "opencode".to_string(),
                to_directory: "/repo/to".to_string(),
                body: "body".to_string(),
                urgency: PeerMessageUrgency::Medium,
                created_at: 1,
                claim_id: Some("claim".to_string()),
                claimed_at: Some(1),
                delivered_at: None,
                read_at: None,
                discarded_at: None,
                last_error: None,
                attempts: 0,
                scope_mismatch: None,
            }
        }

        let first = vec![message("01"), message("ff")];
        let recomposed = vec![message("02"), message("ff")];
        assert_ne!(
            peer_digest_identity(&first),
            peer_digest_identity(&recomposed)
        );
        let reversed = vec![message("ff"), message("01")];
        assert_eq!(
            peer_digest_identity(&first),
            peer_digest_identity(&reversed)
        );
    }

    fn clarification_draft(questions: &[&str]) -> String {
        let mut draft =
            String::from("---\nintent: Exercise the spec clarification drive\nopen_questions:\n");
        for question in questions {
            let mut lines = question.lines();
            draft.push_str("  - ");
            draft.push_str(lines.next().unwrap_or_default());
            draft.push('\n');
            for line in lines {
                draft.push_str("    ");
                draft.push_str(line);
                draft.push('\n');
            }
        }
        draft.push_str("---\n");
        // The synchronous shape gate refuses drafts missing the section
        // grammar before the clarify drive ever sees them; these fixtures
        // exercise clarification, so they must first be shape-valid. The
        // open_questions section mirrors the front-matter list so the drive
        // reads the same questions from whichever source it consults.
        draft.push_str(
            "## intent\nExercise the spec clarification drive.\n\n\
             ## constraints\nNone beyond the questions above.\n\n\
             ## acceptance sketch\nClarify asks resolve and the drive advances.\n\n\
             ## non-goals\nNothing else.\n\n\
             ## open_questions\n",
        );
        for question in questions {
            draft.push_str("- ");
            for (index, line) in question.lines().enumerate() {
                if index > 0 {
                    draft.push_str("  ");
                }
                draft.push_str(line);
                draft.push('\n');
            }
        }
        draft
    }

    fn seed_clarification_campaign(
        rt: &ManagerRuntime,
        campaign_id: &str,
        questions: &[&str],
        ask_cap: i64,
    ) -> PathBuf {
        let now = now_ms();
        rt.store
            .seed_spec_campaign(
                &prefrontal_core_store::work_graph_fixtures::spec_test::SpecCampaignFixture {
                    campaign_id: campaign_id.to_string(),
                    caller_kind: "primary".to_string(),
                    caller_session: Some("parent".to_string()),
                    caller_directory: rt.core_ctx.project_root.to_string_lossy().into_owned(),
                    prompt_json: json!({"prompt": "test clarification batching"}).to_string(),
                    resolved_scope_json: "{}".to_string(),
                    roster_json: "[]".to_string(),
                    selection_mode: "roster".to_string(),
                    effective_config_json: Some(serde_json::json!({"maxPanelSize":5,"iqFloor":{"audit":70.0,"designReview":70.0,"diagnose":80.0,"evaluate":60.0,"explain":50.0},"proMemberMaxPackageTokens":12000,"gather":{"maxPackageTokens":{"audit":48000,"designReview":40000,"diagnose":32000,"evaluate":24000,"explain":12000},"maxSteps":80}}).to_string()),
                    available_models_json: "[\"test-provider/test-model\"]".to_string(),
                    exclude_route_keys_json: "[]".to_string(),
                    subscription_keys_json: "[]".to_string(),
                    caller_provider_id: "provider".to_string(),
                    panel_context: None,
                    caller_harness: None,
                    caller_identity: Some(prefrontal_core_store::ProjectIdentitySnapshot {
                        origin_dir: rt.core_ctx.project_root.to_string_lossy().into_owned(),
                        project_id: "fixture-project".into(),
                        provisional: false,
                        provisional_since: None,
                    }),
                },
                now,
            )
            .unwrap();
        let draft_path = rt
            .core_ctx
            .project_root
            .join(format!("{campaign_id}-clarify.md"));
        let draft = clarification_draft(questions);
        std::fs::write(&draft_path, draft.as_bytes()).unwrap();
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "UPDATE consult SET consult_kind='spec', phase='clarify', phase_epoch=7 WHERE consult_id=?1",
            rusqlite::params![campaign_id],
        )
        .unwrap();
        conn.execute(
            "UPDATE campaign SET phase='clarify', phase_epoch=7, spec_draft_path=?1, spec_draft_digest=?2, clarify_ask_cap=?3 WHERE campaign_id=?4",
            rusqlite::params![
                draft_path.to_string_lossy(),
                sha256_bytes(draft.as_bytes()),
                ask_cap,
                campaign_id
            ],
        )
        .unwrap();
        draft_path
    }

    fn clarification_snapshot(rt: &ManagerRuntime, campaign_id: &str) -> ConsultSnapshot {
        rt.store
            .get_consult_drive_snapshot(campaign_id)
            .unwrap()
            .unwrap()
    }

    #[tokio::test]
    async fn legacy_clarify_without_an_existing_ask_mints_none_and_advances() {
        use prefrontal_core::ask::store::AskStore;

        let rt = runtime();
        let campaign_id = "ct_clarify_no_new_ask";
        seed_clarification_campaign(
            &rt,
            campaign_id,
            &["Which migration trigger should be used?"],
            3,
        );

        assert!(rt
            .campaign
            .spec_drive_clarify_seam(
                rt.campaign_ports(),
                &clarification_snapshot(&rt, campaign_id)
            )
            .await
            .unwrap());
        assert_eq!(
            rt.store.get_campaign(campaign_id).unwrap().unwrap().phase,
            CampaignPhase::SpecRoundsPending
        );
        assert!(
            AskStore::get(rt.store.as_ref(), &format!("clarify-{campaign_id}-n1"))
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn pre_existing_parked_clarify_ask_still_resolves_through_persist_answer() {
        use prefrontal_core::ask::store::AskStore;
        use prefrontal_core::ask::types::PersistAnswerResult;
        use prefrontal_core::campaign::RecordClarificationAskInput;

        let rt = runtime();
        let campaign_id = "ct_clarify_grandfathered";
        let question = "Which migration trigger should be used?";
        let draft_path = seed_clarification_campaign(&rt, campaign_id, &[question], 3);
        let ask_id = format!("clarify-{campaign_id}-n1");
        assert!(matches!(
            rt.store
                .record_clarification_ask(
                    &RecordClarificationAskInput {
                        campaign_id: campaign_id.to_string(),
                        ask_id: ask_id.clone(),
                        question: question.to_string(),
                        context: format!(
                            "Legacy clarification for {}.",
                            draft_path.to_string_lossy()
                        ),
                        parent_session_id: "parent".to_string(),
                        asked_at: now_ms(),
                    },
                    3,
                )
                .unwrap(),
            MutationOutcome::Applied
        ));
        assert!(matches!(
            AskStore::persist_answer(
                rt.store.as_ref(),
                &ask_id,
                "Use first-config-read.",
                now_ms(),
            )
            .unwrap(),
            PersistAnswerResult::Ok {
                already_answered: false,
                ..
            }
        ));

        assert!(rt
            .campaign
            .spec_drive_clarify_seam(
                rt.campaign_ports(),
                &clarification_snapshot(&rt, campaign_id)
            )
            .await
            .unwrap());
        assert!(rt
            .campaign
            .spec_drive_clarify_seam(
                rt.campaign_ports(),
                &clarification_snapshot(&rt, campaign_id)
            )
            .await
            .unwrap());

        let campaign = rt.store.get_campaign(campaign_id).unwrap().unwrap();
        assert_eq!(campaign.phase, CampaignPhase::SpecRoundsPending);
        let clarifications: Vec<Value> =
            serde_json::from_str(&campaign.clarifications_json).unwrap();
        assert_eq!(clarifications.len(), 1);
        assert_eq!(
            clarifications[0].get("ask_id").and_then(Value::as_str),
            Some(ask_id.as_str())
        );
        assert_eq!(
            clarifications[0].get("answer").and_then(Value::as_str),
            Some("Use first-config-read.")
        );
    }

    /// Recording a clarification answer on the campaign is that answer's
    /// delivery: the engine is its only reader and no worker delivery pass
    /// selects the ask. Without delivered_at the ask stayed a delivery
    /// candidate forever.
    #[test]
    fn recording_a_clarification_answer_marks_the_ask_consumed_and_delivered() {
        use prefrontal_core::ask::store::AskStore;
        use prefrontal_core::campaign::{
            RecordClarificationAnswerInput, RecordClarificationAskInput,
        };

        let rt = runtime();
        let campaign_id = "ct_clarify_delivered";
        let question = "Which migration trigger should be used?";
        seed_clarification_campaign(&rt, campaign_id, &[question], 3);
        let ask_id = format!("clarify-{campaign_id}-n1");
        let asked_at = now_ms();
        assert!(matches!(
            rt.store
                .record_clarification_ask(
                    &RecordClarificationAskInput {
                        campaign_id: campaign_id.to_string(),
                        ask_id: ask_id.clone(),
                        question: question.to_string(),
                        context: "Clarification context.".to_string(),
                        parent_session_id: "parent".to_string(),
                        asked_at,
                    },
                    3,
                )
                .unwrap(),
            MutationOutcome::Applied
        ));
        AskStore::persist_answer(
            rt.store.as_ref(),
            &ask_id,
            "Use first-config-read.",
            asked_at + 1,
        )
        .unwrap();
        assert!(matches!(
            rt.store
                .record_clarification_answer(&RecordClarificationAnswerInput {
                    campaign_id: campaign_id.to_string(),
                    ask_id: ask_id.clone(),
                    answer: "Use first-config-read.".to_string(),
                    now: asked_at + 2,
                })
                .unwrap(),
            MutationOutcome::Applied
        ));

        let connection = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        let (consumed_at, delivered_at): (Option<i64>, Option<i64>) = connection
            .query_row(
                "SELECT consumed_at, delivered_at FROM ask_requests WHERE request_id=?1",
                [&ask_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(consumed_at, Some(asked_at + 2));
        assert_eq!(delivered_at, Some(asked_at + 2));
        assert!(!AskStore::list_answered_unconsumed(rt.store.as_ref(), None)
            .unwrap()
            .iter()
            .any(|ask| ask.request_id == ask_id));
    }

    #[test]
    fn clarification_answer_cas_keeps_cancel_and_answer_interleavings_single_winner() {
        use prefrontal_core::ask::store::AskStore;
        use prefrontal_core::ask::types::{AskRecipientKind, PersistAnswerResult, RecordAskInput};

        let rt = runtime();
        let pending = |request_id: &str, task_id: &str| RecordAskInput {
            request_id: Some(request_id.to_string()),
            recipient_kind: AskRecipientKind::ParentSession,
            asker_session_id: task_id.to_string(),
            task_id: Some(task_id.to_string()),
            parent_session_id: Some("ses_parent".to_string()),
            owner_instance_id: Some(BROCA_SUBSTRATE_OWNER.to_string()),
            question: "Which direction?".to_string(),
            context: None,
            why_it_matters: None,
            reversibility: None,
            scope: None,
            material_damage: None,
            refs: None,
            default_decision: None,
            silence_policy: None,
            options: None,
            answer_kind: None,
            urgency: None,
            blocking: Some(true),
            asked_at: Some(1_000),
        };

        AskStore::record(
            rt.store.as_ref(),
            &pending("clarify-cancel-wins", "ct_cancel_wins"),
        )
        .unwrap();
        assert!(AskStore::mark_pending_canceled_by_request_id(
            rt.store.as_ref(),
            "clarify-cancel-wins",
            2_000,
        )
        .unwrap()
        .is_some());
        assert!(matches!(
            AskStore::persist_answer(rt.store.as_ref(), "clarify-cancel-wins", "answer", 2_001)
                .unwrap(),
            PersistAnswerResult::Canceled(_)
        ));

        AskStore::record(
            rt.store.as_ref(),
            &pending("clarify-answer-wins", "ct_answer_wins"),
        )
        .unwrap();
        assert!(matches!(
            AskStore::persist_answer(rt.store.as_ref(), "clarify-answer-wins", "answer", 2_000)
                .unwrap(),
            PersistAnswerResult::Ok {
                already_answered: false,
                ..
            }
        ));
        assert!(matches!(
            AskStore::persist_answer(rt.store.as_ref(), "clarify-answer-wins", "answer", 2_001)
                .unwrap(),
            PersistAnswerResult::Ok {
                already_answered: true,
                ..
            }
        ));
        assert!(matches!(
            AskStore::persist_answer(
                rt.store.as_ref(),
                "clarify-answer-wins",
                "different answer",
                2_002,
            )
            .unwrap(),
            PersistAnswerResult::Conflict(_)
        ));
    }

    #[tokio::test]
    async fn malformed_create_recovery_terminalizes_not_strands() {
        // A `starting`/no-session task whose create_session intent settled Completed with a
        // PERMANENTLY MALFORMED result_json must be TERMINALIZED by recovery (create_failed), not
        // left `starting` forever holding its slot. Before the fix, finalize_terminal's unbound path
        // re-read the corrupt result, returned Ok(false) before the terminal CAS, and recovery
        // reported true while the row stayed `starting`.
        let rt = runtime();
        rt.store
            .record_task(
                &RecordTaskInput {
                    background_task_id: "bg_corrupt".into(),
                    agent: Some("explore".into()),
                    status_snapshot: "starting".into(),
                    task_state: Some("starting".into()),
                    owner_provider_id: Some("prov".into()),
                    model_json: Some("\"m\"".into()),
                    ..Default::default()
                },
                1000,
            )
            .unwrap();
        // A Completed create intent whose result_json is undecodable (corrupt).
        let token = deterministic_create_token("bg_corrupt");
        let effect_id = format!("create-bg_corrupt-{token}");
        rt.store
            .record_intent(
                &prefrontal_core::effects::types::RecordIntentInput {
                    effect_id: effect_id.clone(),
                    task_id: Some("bg_corrupt".into()),
                    effect_type: "create_session".into(),
                    target_session: None,
                    owner_provider: "prov".into(),
                    intent_epoch: 0,
                    transport: Some("in_process".into()),
                    payload_json: "{}".into(),
                    reconcile_deadline: None,
                },
                1000,
            )
            .unwrap();
        rt.store
            .settle_intent(
                &effect_id,
                0,
                &IntentOutcome::Completed {
                    result_json: "not valid json{{{".into(),
                },
                1010,
            )
            .unwrap();

        let task = rt.store.get_task("bg_corrupt").unwrap().unwrap();
        let recovered = rt
            .work
            .recover_one_settled_create(rt.work_context().ports, &task)
            .await;
        assert!(
            recovered,
            "recovery reports success (it actually terminalized)"
        );
        let t = rt.store.get_task("bg_corrupt").unwrap().unwrap();
        assert_eq!(
            t.recovery_state, "terminal",
            "the corrupt-create task is terminalized, NOT stranded starting"
        );
        assert_eq!(t.terminal_reason.as_deref(), Some("create_failed"));
    }

    #[tokio::test]
    async fn terminal_error_sweep_removes_discover_orphan_from_health_snapshot_mutation_proof() {
        let rt = runtime();
        let now = now_ms();
        rt.store
            .record_task(
                &RecordTaskInput {
                    background_task_id: "bg_terminal_health_sweep".into(),
                    status_snapshot: "running".into(),
                    task_state: Some("running".into()),
                    owner_provider_id: Some("prov".into()),
                    ..Default::default()
                },
                now - CRITICAL_UNSETTLED_AGE_FLOOR_MS - 1,
            )
            .unwrap();
        rt.store
            .record_intent(
                &RecordIntentInput {
                    effect_id: "discover-orphan-bg_terminal_health_sweep".into(),
                    task_id: Some("bg_terminal_health_sweep".into()),
                    effect_type: "discover_orphan".into(),
                    target_session: None,
                    owner_provider: "prov".into(),
                    intent_epoch: 1,
                    transport: Some("in_process".into()),
                    payload_json: "{}".into(),
                    reconcile_deadline: None,
                },
                now - CRITICAL_UNSETTLED_AGE_FLOOR_MS - 1,
            )
            .unwrap();
        rt.refresh_health_store_snapshot(now);
        let before = rt.domain_health_at(now).metrics.unwrap();
        assert_eq!(before["sentPendingIntents"], 1);

        let transition = rt
            .work
            .transition_task(
                rt.work_context().ports,
                "bg_terminal_health_sweep",
                TaskTransitionEvent::SessionError,
                |update| update.terminal_reason = Some("session_error".into()),
            )
            .await
            .unwrap();
        assert_eq!(transition, TransitionResult::Applied);
        rt.refresh_health_store_snapshot(now + 1);
        let after = rt.domain_health_at(now + 1).metrics.unwrap();
        assert_eq!(
            after["sentPendingIntents"], 0,
            "removing the in-transaction sweep must leave the dead row visible here"
        );
        let intent = rt
            .store
            .get_intent("discover-orphan-bg_terminal_health_sweep")
            .unwrap()
            .unwrap();
        assert_eq!(intent.status, EffectStatus::Superseded);
        assert_eq!(
            intent.terminal_reason.as_deref(),
            Some("task_terminal:error")
        );
    }

    #[tokio::test]
    async fn status_surfaces_finalization_depth_and_completing_recovery_pressure() {
        // the health surface exposes unsettled finalization-intent depth + the count of
        // completing rows awaiting recovery, so a stuck finalize / delivery pressure is visible.
        let rt = runtime();
        register_parent_heads(&rt);
        rt.store
            .record_task(
                &RecordTaskInput {
                    background_task_id: "bg_h".into(),
                    parent_session_id: Some("ses_p".into()),
                    agent: Some("explore".into()),
                    status_snapshot: "running".into(),
                    task_state: Some("running".into()),
                    owner_provider_id: Some("prov".into()),
                    ..Default::default()
                },
                1000,
            )
            .unwrap();
        rt.store
            .set_task_session("bg_h", "ses_child", 1, 1100)
            .unwrap();
        // Claim + finalize (no host → the abort intent stays sent_pending, the row is
        // completed). The intent is unsettled depth; the parent's notice is an inbox item.
        let task = rt.store.get_task("bg_h").unwrap().unwrap();
        assert!(
            rt.work
                .claim_completion(
                    rt.work_context().ports,
                    &task,
                    i64::MAX,
                    CompletionFreshness::ConfirmedGone
                )
                .await
        );
        let task = rt.store.get_task("bg_h").unwrap().unwrap();
        rt.work
            .finalize_completed_task(
                rt.work_context().ports,
                &task,
                "ses_child",
                "prov",
                Some("r".into()),
            )
            .await
            .unwrap();

        let status = rt.status().unwrap();
        // The abort intent is recorded, unsettled (no host dispatch).
        assert_eq!(
            status["sentPendingIntents"], 1,
            "the abort is unsettled depth"
        );
        assert_eq!(
            status["completingAwaitingRecovery"], 0,
            "row reached terminal, none stuck"
        );
        assert!(status.get("outcomeUnknownIntents").is_some());
    }

    /// Elapsed time alone does not make an unbounded model call a wedge, but
    /// health still names an ordinary request past its allowance.
    #[tokio::test]
    async fn domain_health_tolerates_a_slow_model_op_but_names_a_wedged_one() {
        use subc_client_rs::HealthStatus;
        let rt = runtime();
        rt.refresh_health_store_snapshot(now_ms());
        let _wake = rt.request_liveness.begin("wake.author", 1, 1);
        rt.request_liveness.backdate_all_for_test(60 * 60_000);
        let report = rt.domain_health();
        assert_eq!(report.status, HealthStatus::Ok, "{:?}", report.detail);

        let _status = rt.request_liveness.begin("manager.status", 1, 2);
        rt.request_liveness.backdate_all_for_test(60_000);
        let report = rt.domain_health();
        assert_eq!(report.status, HealthStatus::Degraded);
        assert!(
            report
                .detail
                .as_deref()
                .is_some_and(|detail| detail.starts_with("request 'manager.status' unreplied for")),
            "{:?}",
            report.detail
        );
    }

    /// A foreground `sidekick` call waits for its answer before replying, so it
    /// stays unreplied well past the flat 30 s an ordinary op gets. Health must
    /// not report such a call as degraded: that would make a healthy core look wedged
    /// to its supervisor.
    #[tokio::test]
    async fn domain_health_stays_ok_while_a_foreground_sidekick_is_inside_its_bound() {
        use crate::request_liveness::{RequestLiveness, DEFAULT_STUCK_ALLOWANCE_MS};
        use subc_client_rs::HealthStatus;
        let rt = runtime();
        rt.refresh_health_store_snapshot(now_ms());
        let allowance = RequestLiveness::stuck_allowance_ms("tool_call.sidekick");
        assert!(allowance > DEFAULT_STUCK_ALLOWANCE_MS, "{allowance}");
        let call = rt.request_liveness.begin("tool_call.sidekick", 1, 1);

        rt.request_liveness
            .backdate_all_for_test(DEFAULT_STUCK_ALLOWANCE_MS + 1_602);
        let report = rt.domain_health();
        assert_eq!(report.status, HealthStatus::Ok, "{:?}", report.detail);

        // Still ok one second before its own bound runs out.
        rt.request_liveness
            .backdate_all_for_test(allowance - DEFAULT_STUCK_ALLOWANCE_MS - 1_602 - 1_000);
        let report = rt.domain_health();
        assert_eq!(report.status, HealthStatus::Ok, "{:?}", report.detail);
        drop(call);
    }

    /// The longer bound is the sidekick call's own, not an exemption: a foreground
    /// call still unreplied past it is a wedge, and health names it with its age.
    #[tokio::test]
    async fn domain_health_names_a_foreground_sidekick_held_past_its_own_bound() {
        use crate::request_liveness::RequestLiveness;
        use subc_client_rs::HealthStatus;
        let rt = runtime();
        rt.refresh_health_store_snapshot(now_ms());
        let allowance = RequestLiveness::stuck_allowance_ms("tool_call.sidekick");
        let call = rt.request_liveness.begin("tool_call.sidekick", 1, 1);
        rt.request_liveness.backdate_all_for_test(allowance + 1_000);

        let report = rt.domain_health();
        assert_eq!(report.status, HealthStatus::Degraded);
        let detail = report.detail.expect("a degraded report names its cause");
        let age_ms: i64 = detail
            .strip_prefix("request 'tool_call.sidekick' unreplied for ")
            .and_then(|rest| rest.strip_suffix("ms"))
            .and_then(|age| age.parse().ok())
            .unwrap_or_else(|| panic!("unexpected detail: {detail}"));
        assert!(age_ms > allowance, "{age_ms} <= {allowance}");
        drop(call);
    }

    /// Giving held ops their own bounds leaves every other op on the flat
    /// threshold: an ordinary store-backed op or tool call past 30 s is a wedge.
    #[tokio::test]
    async fn domain_health_degrades_for_an_ordinary_op_past_the_default_threshold() {
        use crate::request_liveness::DEFAULT_STUCK_ALLOWANCE_MS;
        use subc_client_rs::HealthStatus;
        for method in ["work.get", "tool_call.knowhow"] {
            let rt = runtime();
            rt.refresh_health_store_snapshot(now_ms());
            let request = rt.request_liveness.begin(method, 1, 1);
            rt.request_liveness
                .backdate_all_for_test(DEFAULT_STUCK_ALLOWANCE_MS + 1_000);
            let report = rt.domain_health();
            assert_eq!(report.status, HealthStatus::Degraded, "{method}");
            assert!(
                report.detail.as_deref().is_some_and(
                    |detail| detail.starts_with(&format!("request '{method}' unreplied for "))
                ),
                "{method}: {:?}",
                report.detail
            );
            drop(request);
        }
    }

    #[tokio::test]
    async fn domain_health_reports_ok_below_thresholds_and_names_a_completing_backlog() {
        use subc_client_rs::HealthStatus;
        let rt = runtime();
        // Idle runtime: everything below thresholds → ok, metrics present. Health reads the
        // precomputed snapshot (never the store), so refresh it the way the recovery cadence does.
        rt.refresh_health_store_snapshot(now_ms());
        let report = rt.domain_health();
        assert_eq!(report.status, HealthStatus::Ok);
        assert!(report.detail.is_none());
        let metrics = report.metrics.expect("metrics always attached");
        assert!(metrics.get("sentPendingIntents").is_some());
        assert!(metrics.get("requests").is_some());

        // Strand COMPLETING_BACKLOG+1 rows in `completing` → degraded naming the backlog.
        for i in 0..6 {
            let id = format!("bg_hb{i}");
            rt.store
                .record_task(
                    &RecordTaskInput {
                        background_task_id: id.clone(),
                        parent_session_id: Some("ses_p".into()),
                        agent: Some("explore".into()),
                        status_snapshot: "running".into(),
                        task_state: Some("running".into()),
                        owner_provider_id: Some("prov".into()),
                        ..Default::default()
                    },
                    1000,
                )
                .unwrap();
            rt.store
                .set_task_session(&id, &format!("ses_hb{i}"), 1, 1100)
                .unwrap();
            let task = rt.store.get_task(&id).unwrap().unwrap();
            assert!(
                rt.work
                    .claim_completion(
                        rt.work_context().ports,
                        &task,
                        i64::MAX,
                        CompletionFreshness::ConfirmedGone
                    )
                    .await
            );
        }
        rt.refresh_health_store_snapshot(now_ms());
        let report = rt.domain_health();
        assert_eq!(report.status, HealthStatus::Degraded);
        assert!(
            report
                .detail
                .as_deref()
                .unwrap_or("")
                .contains("stuck completing"),
            "detail names the completing backlog: {:?}",
            report.detail
        );
    }

    #[test]
    fn revival_nudge_delivery_rechecks_live_generation_and_declaration() {
        let baseline_seq = MessageOrder::from("msg-a");
        let baseline = (1_000, Some(&baseline_seq));
        assert_eq!(
            revival_wake_recheck(
                HostStatusProbe::Idle,
                baseline,
                (1_001, Some(&MessageOrder::from("msg-b"))),
                false,
            ),
            RevivalWakeRecheck::SuppressRecovered,
            "a generation fresher than the nudge baseline suppresses the stale death claim"
        );
        assert_eq!(
            revival_wake_recheck(HostStatusProbe::Active, baseline, baseline, false),
            RevivalWakeRecheck::DeferLive,
            "an active session is rechecked later instead of receiving a death assertion"
        );
        assert_eq!(
            revival_wake_recheck(HostStatusProbe::Idle, baseline, baseline, true),
            RevivalWakeRecheck::DeferLive,
            "an idle declaration is left for declaration-first harvest"
        );
        assert_eq!(
            revival_wake_recheck(HostStatusProbe::Idle, baseline, baseline, false),
            RevivalWakeRecheck::Deliver,
            "sustained no-generation idle without a declaration retains the fallback wake"
        );
    }

    #[test]
    fn handles_only_manager_ops() {
        assert!(ManagerRuntime::handles("manager.status"));
        assert!(!ManagerRuntime::handles("athena.campaign_raw"));
        assert!(!ManagerRuntime::handles("athena.resolve_campaign_decision"));
        assert!(!ManagerRuntime::handles("campaign.evidence_query"));
        assert!(ManagerRuntime::handles("athena.spec_status"));
        assert!(ManagerRuntime::handles("work.settle"));
        assert!(ManagerRuntime::handles("work.restamp"));
        assert!(ManagerRuntime::handles("work.rescore"));
        assert!(ManagerRuntime::handles(
            work_view_render::OP_RENDER_SCOPED_LIST
        ));
        assert!(ManagerRuntime::handles(work_view_render::OP_RENDER_SHOW));
        assert!(ManagerRuntime::handles(work_view_render::OP_RENDER_VALUE));
        assert!(ManagerRuntime::handles("projects.overview"));
        assert!(!ManagerRuntime::handles("work.create"));
        assert!(!ManagerRuntime::handles("manager.unknown"));
        // The council ops were retired with the host council stack; nothing may still route them.
        for retired in [
            "council.prepare_prompt",
            "council.finalize",
            "council.launch_members",
        ] {
            assert!(!ManagerRuntime::handles(retired), "{retired}");
        }
    }

    #[tokio::test]
    async fn projects_overview_primary_session_carries_registry_activity_and_flag() {
        let rt = runtime();
        rt.store
            .upsert_primary_session_evidence_with_project_identity(
                "ses_primary",
                "/repo/aft",
                &prefrontal_core_store::ProjectIdentitySnapshot::new(
                    ("/repo/aft").to_string(),
                    "fixture-project",
                    false,
                    None,
                )
                .unwrap(),
                1_784_900_000_000,
            )
            .unwrap();

        let reply = rt.dispatch("projects.overview", json!({})).await.unwrap();
        assert_eq!(reply["schema_version"], 1);
        let projects = reply["projects"].as_array().unwrap();
        assert_eq!(projects.len(), 1);
        let project = &projects[0];
        assert_eq!(project["projectRoot"], "/repo/aft");
        assert!(
            project["projectId"].is_null(),
            "no registry configured -> null projectId"
        );
        let agent = &project["agents"][0];
        assert_eq!(agent["sessionId"], "ses_primary");
        assert_eq!(agent["isPrimary"], true);
        assert_eq!(agent["lastActivityMs"], 1_784_900_000_000_i64);
    }

    #[tokio::test]
    async fn projects_overview_preserves_golden_shape_and_adds_registry_identity() {
        use prefrontal_core_store::agent_registry::{
            AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
        };

        let rt = runtime();
        rt.store
            .upsert_primary_session_evidence_with_project_identity(
                "ses_registry_overview",
                "/repo/registry",
                &prefrontal_core_store::ProjectIdentitySnapshot::new(
                    ("/repo/registry").to_string(),
                    "fixture-project",
                    false,
                    None,
                )
                .unwrap(),
                100,
            )
            .unwrap();
        let expected: Value = serde_json::from_str(include_str!(
            "../tests/fixtures/agent_registry_projection/projects_overview_pre_agent_id.json"
        ))
        .unwrap();
        let before = rt.dispatch("projects.overview", json!({})).await.unwrap();
        assert_eq!(
            before, expected,
            "the pre-change projection remains exact without a match"
        );

        let binding = rt.store.ensure_local_machine_binding().unwrap();
        let registry_agent = rt
            .store
            .create_agent_row(&CreateAgentRow {
                name: "Registry agent".into(),
                tag: "registry-overview".into(),
                role: AgentRole::Assistant,
                project_id: None,
                workspace_id: None,
                persona_ref: None,
                residence: AgentResidence {
                    machine_id: binding.machine_id,
                    harness: ResidenceHarness::OpenCode,
                    address_json: r#"{"server":"overview-server","session":"ses_registry_overview","version":1}"#.into(),
                    epoch: 0,
                    state: ResidenceState::Live,
                },
                created_at_ms: 101,
            })
            .unwrap();

        let after = rt.dispatch("projects.overview", json!({})).await.unwrap();
        assert_eq!(
            after["projects"][0]["agents"][0]["agent_id"],
            registry_agent.agent_id
        );
        // The registry agent resident in the session now also supplies what the
        // retired peer roster used to: its name and residence harness. Every
        // other field of the pre-change projection is unchanged.
        let mut decoded_old_shape = after;
        let agent = decoded_old_shape["projects"][0]["agents"][0]
            .as_object_mut()
            .unwrap();
        agent.remove("agent_id");
        assert_eq!(agent.remove("displayName"), Some(json!("Registry agent")));
        assert_eq!(agent.remove("displayNameSource"), Some(json!("peers")));
        assert_eq!(
            agent.remove("brocaLineage"),
            Some(json!({
                "projectRoot": "/repo/registry",
                "harness": "opencode",
                "session": "ses_registry_overview",
            }))
        );
        let mut expected_rest = expected;
        let expected_agent = expected_rest["projects"][0]["agents"][0]
            .as_object_mut()
            .unwrap();
        expected_agent.remove("displayName");
        expected_agent.remove("displayNameSource");
        assert_eq!(
            decoded_old_shape, expected_rest,
            "the registry identity leaves every other overview field unchanged"
        );
    }

    #[tokio::test]
    async fn projects_overview_display_name_precedence_reports_its_source() {
        use prefrontal_core_store::agent_registry::{
            AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
        };
        let rt = runtime();
        // A registry agent residing in the session supplies its registry name.
        let upsert_peer = |session: &str, name: &str, role| {
            let machine = rt.store.ensure_local_machine_binding().unwrap();
            rt.store
                .create_agent_row(&CreateAgentRow {
                    name: name.into(),
                    tag: "peer".into(),
                    role,
                    project_id: (role == AgentRole::Head).then(|| "fixture-project".into()),
                    workspace_id: None,
                    persona_ref: None,
                    residence: AgentResidence {
                        machine_id: machine.machine_id,
                        harness: ResidenceHarness::OpenCode,
                        address_json: format!(
                            r#"{{"server":"local","session":"{session}","version":1}}"#
                        ),
                        epoch: 0,
                        state: ResidenceState::Live,
                    },
                    created_at_ms: 1,
                })
                .unwrap()
        };
        rt.store
            .upsert_primary_session_evidence_with_project_identity(
                "ses_seat",
                "/repo/aft",
                &prefrontal_core_store::ProjectIdentitySnapshot::new(
                    ("/repo/aft").to_string(),
                    "fixture-project",
                    false,
                    None,
                )
                .unwrap(),
                100,
            )
            .unwrap();
        let seat = upsert_peer("ses_seat", "Peer Name", AgentRole::Head);
        rt.store
            .board_owner_post(
                &RoomIdentity::new("opencode", "ses_seat"),
                &serde_json::from_value(
                    json!({"lane":"status","kind":"status","blockId":"status.main","props":{"text":"Working"},"sendId":"overview"}),
                )
                .unwrap(),
            )
            .unwrap();
        rt.store
            .upsert_primary_session_evidence_with_project_identity(
                "ses_peer_only",
                "/repo/aft",
                &prefrontal_core_store::ProjectIdentitySnapshot::new(
                    ("/repo/aft").to_string(),
                    "fixture-project",
                    false,
                    None,
                )
                .unwrap(),
                100,
            )
            .unwrap();
        upsert_peer("ses_peer_only", "Peer Only", AgentRole::Assistant);
        // Derive a label when the session has no registered peer name.
        rt.store
            .upsert_primary_session_evidence_with_project_identity(
                "ses_bare",
                "/repo/aft",
                &prefrontal_core_store::ProjectIdentitySnapshot::new(
                    ("/repo/aft").to_string(),
                    "fixture-project",
                    false,
                    None,
                )
                .unwrap(),
                100,
            )
            .unwrap();

        let reply = rt.dispatch("projects.overview", json!({})).await.unwrap();
        let agents = reply["projects"][0]["agents"].as_array().unwrap();
        let by_session = |sid: &str| -> &Value {
            agents
                .iter()
                .find(|agent| agent["sessionId"] == sid)
                .unwrap()
        };
        assert_eq!(by_session("ses_seat")["displayName"], "Peer Name");
        assert_eq!(by_session("ses_seat")["displayNameSource"], "peers");
        assert_eq!(by_session("ses_seat")["agent_id"], seat.agent_id);
        assert!(
            by_session("ses_seat")["boardRoomId"].is_null(),
            "a native board is not a room"
        );
        assert_eq!(by_session("ses_peer_only")["displayName"], "Peer Only");
        assert_eq!(by_session("ses_peer_only")["displayNameSource"], "peers");
        assert_eq!(by_session("ses_bare")["displayNameSource"], "derived");
        // The derived label is the directory basename plus a short session suffix,
        // never a bare session id.
        let derived = by_session("ses_bare")["displayName"].as_str().unwrap();
        assert!(derived.starts_with("aft ("), "basename prefix: {derived}");
        assert!(derived.ends_with("are)"), "session suffix: {derived}");
        assert_ne!(derived, "ses_bare");
    }

    #[tokio::test]
    async fn projects_overview_session_without_board_room_has_null_board_room_id() {
        let rt = runtime();
        rt.store
            .upsert_primary_session_evidence_with_project_identity(
                "ses_noboard",
                "/repo/aft",
                &prefrontal_core_store::ProjectIdentitySnapshot::new(
                    ("/repo/aft").to_string(),
                    "fixture-project",
                    false,
                    None,
                )
                .unwrap(),
                100,
            )
            .unwrap();
        let reply = rt.dispatch("projects.overview", json!({})).await.unwrap();
        let agent = &reply["projects"][0]["agents"][0];
        assert!(
            agent["boardRoomId"].is_null(),
            "no board room -> null, never a synthesized id"
        );
    }

    #[tokio::test]
    async fn projects_overview_pending_asks_attribute_and_exclude_resolved() {
        use prefrontal_core::ask::store::AskStore;
        use prefrontal_core::ask::types::{AskRecipientKind, RecordAskInput};
        let rt = runtime();
        rt.store
            .upsert_primary_session_evidence_with_project_identity(
                "ses_a",
                "/repo/a",
                &prefrontal_core_store::ProjectIdentitySnapshot::new(
                    ("/repo/a").to_string(),
                    "fixture-project",
                    false,
                    None,
                )
                .unwrap(),
                100,
            )
            .unwrap();
        rt.store
            .upsert_primary_session_evidence_with_project_identity(
                "ses_b",
                "/repo/b",
                &prefrontal_core_store::ProjectIdentitySnapshot::new(
                    ("/repo/b").to_string(),
                    "fixture-project",
                    false,
                    None,
                )
                .unwrap(),
                100,
            )
            .unwrap();
        let record = |session: &str, id: &str| {
            AskStore::record(
                rt.store.as_ref(),
                &RecordAskInput {
                    request_id: Some(id.into()),
                    recipient_kind: AskRecipientKind::User,
                    asker_session_id: session.into(),
                    task_id: None,
                    parent_session_id: None,
                    owner_instance_id: None,
                    question: "q".into(),
                    context: None,
                    why_it_matters: None,
                    reversibility: None,
                    scope: None,
                    material_damage: None,
                    refs: None,
                    default_decision: None,
                    silence_policy: None,
                    options: None,
                    answer_kind: None,
                    urgency: None,
                    blocking: None,
                    asked_at: Some(1),
                },
            )
            .unwrap();
        };
        record("ses_a", "ask_a_pending");
        record("ses_b", "ask_b_pending");
        // Resolved asks for ses_a that must NOT count toward pendingAsks.
        record("ses_a", "ask_a_answered");
        record("ses_a", "ask_a_canceled");
        record("ses_a", "ask_a_proceeded");
        AskStore::persist_answer(rt.store.as_ref(), "ask_a_answered", "ans", 2).unwrap();
        AskStore::mark_canceled_by_request_id(rt.store.as_ref(), "ask_a_canceled", 2).unwrap();
        AskStore::mark_auto_proceeded(rt.store.as_ref(), "ask_a_proceeded", 2).unwrap();

        let reply = rt.dispatch("projects.overview", json!({})).await.unwrap();
        let projects = reply["projects"].as_array().unwrap();
        let project =
            |root: &str| -> &Value { projects.iter().find(|p| p["projectRoot"] == root).unwrap() };
        assert_eq!(
            project("/repo/a")["attention"]["pendingAsks"],
            1,
            "answered, canceled, and auto-proceeded asks are excluded"
        );
        assert_eq!(project("/repo/b")["attention"]["pendingAsks"], 1);
    }

    #[tokio::test]
    async fn projects_overview_excludes_temp_directory_projects() {
        let rt = runtime();
        rt.store
            .upsert_primary_session_evidence_with_project_identity(
                "ses_real",
                "/repo/aft",
                &prefrontal_core_store::ProjectIdentitySnapshot::new(
                    ("/repo/aft").to_string(),
                    "fixture-project",
                    false,
                    None,
                )
                .unwrap(),
                100,
            )
            .unwrap();
        rt.store
            .upsert_primary_session_evidence_with_project_identity(
                "ses_temp",
                "/tmp/alfonso-scratch",
                &prefrontal_core_store::ProjectIdentitySnapshot::new(
                    ("/tmp/alfonso-scratch").to_string(),
                    "fixture-project",
                    false,
                    None,
                )
                .unwrap(),
                100,
            )
            .unwrap();
        let reply = rt.dispatch("projects.overview", json!({})).await.unwrap();
        let roots: Vec<&str> = reply["projects"]
            .as_array()
            .unwrap()
            .iter()
            .map(|project| project["projectRoot"].as_str().unwrap())
            .collect();
        assert!(roots.contains(&"/repo/aft"), "{roots:?}");
        assert!(
            !roots.contains(&"/tmp/alfonso-scratch"),
            "temp dirs are not projects: {roots:?}"
        );
    }

    #[tokio::test]
    async fn projects_overview_keeps_project_roots_with_worker_like_names() {
        let rt = runtime();
        for (session_id, directory) in [
            ("ses_pool_project", "/repo/pool-service"),
            ("ses_bg_project", "/repo/bg_project"),
            (
                "ses_worker_worktree",
                "/Users/example/data/cortexkit/alfonso/worktrees/project/bg_worker",
            ),
        ] {
            rt.store
                .upsert_primary_session_evidence_with_project_identity(
                    session_id,
                    directory,
                    &prefrontal_core_store::ProjectIdentitySnapshot::new(
                        directory.to_string(),
                        "fixture-project",
                        false,
                        None,
                    )
                    .unwrap(),
                    100,
                )
                .unwrap();
        }

        let reply = rt.dispatch("projects.overview", json!({})).await.unwrap();
        let roots: Vec<&str> = reply["projects"]
            .as_array()
            .unwrap()
            .iter()
            .map(|project| project["projectRoot"].as_str().unwrap())
            .collect();
        assert!(roots.contains(&"/repo/pool-service"), "{roots:?}");
        assert!(roots.contains(&"/repo/bg_project"), "{roots:?}");
        assert!(
            !roots.contains(&"/Users/example/data/cortexkit/alfonso/worktrees/project/bg_worker"),
            "worker worktrees are not projects: {roots:?}"
        );
    }

    #[tokio::test]
    async fn projects_overview_does_not_resolve_identity_from_a_retained_origin() {
        let consumer = Arc::new(FakeProjectsConsumer::default());
        *consumer.resolve_result.lock().unwrap() = Some(ProjectsResolveResult {
            project_id: "ckproj_123".into(),
            workspace_id: None,
            via: None,
            generation: None,
            workspace_root: None,
            implicit: None,
        });
        let rt = runtime_with_projects_consumer(Arc::clone(&consumer));
        rt.store
            .upsert_primary_session_evidence_with_project_identity(
                "ses_primary",
                "/repo/aft",
                &prefrontal_core_store::ProjectIdentitySnapshot::new(
                    ("/repo/aft").to_string(),
                    "fixture-project",
                    false,
                    None,
                )
                .unwrap(),
                100,
            )
            .unwrap();

        let reply = rt.dispatch("projects.overview", json!({})).await.unwrap();

        assert!(reply["projects"][0]["projectId"].is_null());
        assert!(consumer.resolve_calls.lock().unwrap().is_empty());
    }

    fn sqlite_total_rows(path: &Path) -> i64 {
        let connection = rusqlite::Connection::open(path).unwrap();
        let tables = connection
            .prepare(
                "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'",
            )
            .unwrap()
            .query_map([], |row| row.get::<_, String>(0))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        tables
            .into_iter()
            .map(|table| {
                let escaped = table.replace('"', "\"\"");
                connection
                    .query_row(&format!("SELECT COUNT(*) FROM \"{escaped}\""), [], |row| {
                        row.get::<_, i64>(0)
                    })
                    .unwrap()
            })
            .sum()
    }

    #[derive(Debug, serde::Deserialize)]
    struct DisplayReadContractFixture {
        #[serde(rename = "_provenance")]
        provenance: String,
        #[serde(rename = "_delivery_notes")]
        delivery_notes: DisplayReadDeliveryNotes,
        vectors: Vec<DisplayReadContractVector>,
    }

    #[derive(Debug, serde::Deserialize)]
    struct DisplayReadDeliveryNotes {
        consumer_ping_fields: Vec<String>,
    }

    #[derive(Debug, serde::Deserialize)]
    struct DisplayReadContractVector {
        name: String,
        #[serde(default)]
        drive: Option<DisplayReadRingDrive>,
        request: Value,
        reply: Value,
    }

    #[derive(Debug, serde::Deserialize)]
    struct DisplayReadRingDrive {
        session: String,
        #[serde(rename = "ringEntries")]
        ring_entries: usize,
        frames: Vec<DisplayReadDrivenFrame>,
    }

    #[derive(Debug, serde::Deserialize)]
    struct DisplayReadDrivenFrame {
        #[serde(rename = "messageID")]
        message_id: String,
        chunk: String,
        #[serde(rename = "partType")]
        part_type: DisplayPartType,
    }

    fn display_read_fixture() -> DisplayReadContractFixture {
        serde_json::from_str(include_str!(
            "../tests/fixtures/harness_display/contract_vectors.json"
        ))
        .expect("display read fixture parses")
    }

    fn seed_display_ring(runtime: &ManagerRuntime, session_id: &str, ring_entries: usize) {
        runtime.harness_sessions.lock().unwrap().insert(
            session_id.into(),
            PinnedHarnessSession {
                projection: Some(Arc::new(SessionProjection::new(ring_entries).unwrap())),
            },
        );
    }

    fn drive_coalesced_display(
        runtime: &Arc<ManagerRuntime>,
        session_id: &str,
        frames: impl IntoIterator<Item = DisplayReadDrivenFrame>,
    ) {
        for frame in frames {
            runtime.ingest_display_delta(DisplayDeltaIngress {
                session_id: session_id.to_string(),
                message_id: frame.message_id,
                delta_text: frame.chunk,
                part_type: frame.part_type,
                // A fixture drain turns each producer delta into one real coalesced output frame
                // without sleeping through the wall-clock tick in a deterministic unit test.
                flush: true,
            });
        }
    }

    #[tokio::test]
    async fn display_read_contract_vectors_are_producer_real_from_a_driven_ring() {
        let fixture = display_read_fixture();
        assert!(fixture.provenance.contains("Producer-real"));
        assert_eq!(
            fixture.vectors.len(),
            6,
            "display-read vector census is contractual"
        );
        for field in [
            "absent",
            "seq",
            "frame",
            "frames",
            "windowExpired",
            "oldestSeq",
            "kind",
            "sessionID",
            "messageID",
            "chunk",
            "partType",
        ] {
            assert!(
                fixture
                    .delivery_notes
                    .consumer_ping_fields
                    .iter()
                    .any(|candidate| candidate == field),
                "delivery notes must name consumer field {field}"
            );
        }
        for vector in fixture.vectors {
            let runtime = runtime();
            if let Some(drive) = vector.drive {
                seed_display_ring(&runtime, &drive.session, drive.ring_entries);
                drive_coalesced_display(&runtime, &drive.session, drive.frames);
            }
            let actual = runtime
                .attachments_runtime_session_display_read(vector.request)
                .expect("fixture request is accepted");
            assert_eq!(
                serde_json::to_vec(&actual).expect("serialize producer reply"),
                serde_json::to_vec(&vector.reply).expect("serialize committed reply"),
                "producer-real reply bytes for {}",
                vector.name
            );
        }
    }

    #[tokio::test]
    async fn mutation_proof_expired_since_returns_window_expired_with_oldest_seq() {
        let runtime = runtime();
        seed_display_ring(&runtime, "ses_display_expired_proof", 2);
        drive_coalesced_display(
            &runtime,
            "ses_display_expired_proof",
            [
                DisplayReadDrivenFrame {
                    message_id: "msg_display".into(),
                    chunk: "one".into(),
                    part_type: DisplayPartType::Text,
                },
                DisplayReadDrivenFrame {
                    message_id: "msg_display".into(),
                    chunk: "two".into(),
                    part_type: DisplayPartType::Text,
                },
                DisplayReadDrivenFrame {
                    message_id: "msg_display".into(),
                    chunk: "three".into(),
                    part_type: DisplayPartType::Text,
                },
            ],
        );

        let reply = runtime
            .attachments_runtime_session_display_read(
                json!({ "session": "ses_display_expired_proof", "sinceSeq": 0 }),
            )
            .expect("expired cursor is a typed reply, not an error");

        assert_eq!(reply["windowExpired"]["oldestSeq"], json!(2));
        assert!(
            reply.get("frames").is_none(),
            "an expired cursor must not silently resemble a contiguous empty increment"
        );
    }

    #[tokio::test]
    async fn mutation_proof_display_read_is_repeatable_and_read_only_for_the_same_since_seq() {
        let runtime = runtime();
        seed_display_ring(&runtime, "ses_display_repeatable", 2);
        drive_coalesced_display(
            &runtime,
            "ses_display_repeatable",
            [DisplayReadDrivenFrame {
                message_id: "msg_display".into(),
                chunk: "paint".into(),
                part_type: DisplayPartType::Text,
            }],
        );
        let params = json!({ "session": "ses_display_repeatable", "sinceSeq": 0 });

        let first = runtime
            .attachments_runtime_session_display_read(params.clone())
            .expect("first display read succeeds");
        let second = runtime
            .attachments_runtime_session_display_read(params)
            .expect("second display read succeeds");

        assert_eq!(first, second, "the phone, not the server, owns the cursor");
    }

    #[tokio::test]
    async fn display_deltas_coalesce_at_ingress() {
        let runtime = runtime();
        runtime
            .prepare_harness_subscription(&json!({"session_id": "ses_display"}))
            .unwrap();
        for delta in ["read ", "at ", "cadence"] {
            runtime.ingest_display_delta(DisplayDeltaIngress {
                session_id: "ses_display".into(),
                message_id: "msg_display".into(),
                delta_text: delta.into(),
                part_type: DisplayPartType::Text,
                flush: false,
            });
        }
        tokio::time::sleep(Duration::from_millis(350)).await;

        let frames = runtime
            .harness_projection("ses_display")
            .unwrap()
            .retained_stream_events();
        assert_eq!(
            frames,
            vec![HarnessV1StreamEvent::Display(DisplayStreamFrame::Display {
                session_id: "ses_display".into(),
                message_id: "msg_display".into(),
                chunk: "read at cadence".into(),
                part_type: DisplayPartType::Text,
            })]
        );
    }

    #[tokio::test]
    async fn display_ingest_and_ring_delivery_do_not_wait_for_the_store_writer() {
        let runtime = runtime();
        let session = "ses_display_writer";
        seed_display_ring(&runtime, session, 8);
        let projection = runtime.harness_projection(session).unwrap();
        let mut display_changed = projection.subscribe_display();
        let writer_store = Arc::clone(&runtime.store);
        let (held_tx, held_rx) = std::sync::mpsc::channel();
        let writer = std::thread::spawn(move || {
            writer_store
                .with_board_write_for_test(|conn| {
                    conn.execute_batch("CREATE TABLE display_writer_hold (id INTEGER)")?;
                    held_tx.send(()).unwrap();
                    std::thread::sleep(Duration::from_millis(1500));
                    Ok(())
                })
                .unwrap();
        });
        held_rx.recv().unwrap();
        let started = std::time::Instant::now();
        for (text, flush) in [("timer", false), ("flushed", true)] {
            runtime.ingest_display_delta(DisplayDeltaIngress {
                session_id: session.into(),
                message_id: "msg_display_writer".into(),
                delta_text: text.into(),
                part_type: DisplayPartType::Text,
                flush: flush,
            });
            tokio::time::timeout(Duration::from_millis(800), display_changed.changed())
                .await
                .expect("display ring must wake while the writer is held")
                .unwrap();
            display_changed.borrow_and_update();
        }
        let elapsed = started.elapsed();
        let writer_finished = writer.is_finished();
        writer.join().unwrap();
        eprintln!("display ingress + timer + flush under held writer: {elapsed:?}");
        assert!(!writer_finished && elapsed < Duration::from_millis(1000));
        assert_eq!(
            projection.retained_stream_events(),
            ["timer", "flushed"]
                .map(
                    |text| HarnessV1StreamEvent::Display(DisplayStreamFrame::Display {
                        session_id: session.into(),
                        message_id: "msg_display_writer".into(),
                        chunk: text.into(),
                        part_type: DisplayPartType::Text,
                    })
                )
                .to_vec()
        );
    }

    #[tokio::test]
    async fn display_ingest_drops_unknown_projection_until_subscription_setup() {
        let runtime = runtime();
        let session = "ses_display_unknown";
        runtime.ingest_display_delta(DisplayDeltaIngress {
            session_id: session.into(),
            message_id: "msg_display_unknown".into(),
            delta_text: "dropped".into(),
            part_type: DisplayPartType::Text,
            flush: true,
        });
        assert!(
            runtime.harness_display_projection(session).is_none(),
            "display must not initialize a missing projection"
        );
        seed_display_ring(&runtime, session, 8);
        let projection = runtime.harness_display_projection(session).unwrap();
        assert!(projection.retained_stream_events().is_empty());
        runtime.ingest_display_delta(DisplayDeltaIngress {
            session_id: session.into(),
            message_id: "msg_display_unknown".into(),
            delta_text: "next frame".into(),
            part_type: DisplayPartType::Text,
            flush: true,
        });
        assert_eq!(
            projection.retained_stream_events(),
            vec![HarnessV1StreamEvent::Display(DisplayStreamFrame::Display {
                session_id: session.into(),
                message_id: "msg_display_unknown".into(),
                chunk: "next frame".into(),
                part_type: DisplayPartType::Text,
            })]
        );
    }

    #[tokio::test]
    async fn unknown_manager_op_reports_unknown_method() {
        let rt = runtime();
        let err = rt
            .dispatch("manager.frobnicate", json!({}))
            .await
            .err()
            .unwrap();
        assert_eq!(err.code, "unknown_method");
    }

    #[tokio::test]
    async fn spec_v2_operations_are_not_handled_or_dispatched() {
        let rt = runtime();
        for operation in ["work.spec_command", "spec.v2.control", "spec.v2.status"] {
            assert!(!ManagerRuntime::handles(operation), "{operation}");
            let error = rt.dispatch(operation, json!({})).await.unwrap_err();
            assert_eq!(error.code, "unknown_method", "{operation}");
        }
    }

    #[tokio::test]
    async fn status_is_readable_on_a_fresh_runtime() {
        let rt = runtime();
        let status = rt.dispatch("manager.status", json!({})).await.unwrap();
        assert_eq!(status["lastEventSeq"], 0);
        assert_eq!(status["intentCount"], 0);
    }

    include!("manager_runtime/session_liveness_tests.rs");

    fn record_owned_intent(
        rt: &Arc<ManagerRuntime>,
        effect_id: &str,
        effect_type: &str,
        task_id: Option<&str>,
        owner_provider: &str,
        now: i64,
    ) {
        use prefrontal_core::effects::store::EffectStore;
        rt.store
            .record_intent(
                &prefrontal_core::effects::types::RecordIntentInput {
                    effect_id: effect_id.into(),
                    task_id: task_id.map(str::to_owned),
                    effect_type: effect_type.into(),
                    target_session: Some("ses_parent".into()),
                    owner_provider: owner_provider.into(),
                    intent_epoch: 3,
                    transport: Some("in_process".into()),
                    payload_json: "{}".into(),
                    reconcile_deadline: None,
                },
                now,
            )
            .unwrap();
    }

    #[tokio::test]
    async fn a_ready_intent_clears_an_owner_hold_only_for_a_wake() {
        use prefrontal_core::effects::store::EffectStore;
        let rt = runtime();
        let now = now_ms();
        for (effect_id, effect_type) in [
            ("abort-usable-owner", "abort_session"),
            ("notify-usable-owner", "notify_parent"),
        ] {
            record_owned_intent(
                &rt,
                effect_id,
                effect_type,
                None,
                BROCA_SUBSTRATE_OWNER,
                now,
            );
            // Production holds only wakes. The hold planted on the non-wake intent shows
            // whether preparation issued a clear: it survives only if no clear ran.
            rt.store
                .mark_owner_held(effect_id, "/repo/usable-owner", now, now + 60_000)
                .unwrap();
            let mut intent = rt.store.get_intent(effect_id).unwrap().unwrap();
            assert_eq!(
                rt.prepare_reconcile_intent_owner(&mut intent, now),
                ReconcileOwnerPreparation::Ready
            );
        }
        let held = rt
            .store
            .list_owner_held_intents()
            .unwrap()
            .into_iter()
            .map(|held| held.effect_id)
            .collect::<Vec<_>>();
        assert_eq!(
            held,
            vec!["abort-usable-owner".to_string()],
            "a ready wake ends its hold; a non-wake intent issues no clear"
        );
    }

    #[tokio::test]
    async fn cosmetic_intent_backlog_stays_healthy_but_a_critical_intent_degrades_health() {
        use prefrontal_core::effects::store::EffectStore;
        use prefrontal_core::effects::types::{IntentOutcome, RecordIntentInput};
        use subc_client_rs::HealthStatus;

        let rt = runtime();
        let now = now_ms();
        for id in ["patch-one", "patch-two"] {
            rt.store
                .record_intent(
                    &RecordIntentInput {
                        effect_id: id.into(),
                        task_id: None,
                        effect_type: "patch_tool_metadata".into(),
                        target_session: Some("ses_parent".into()),
                        owner_provider: "prov_pruned".into(),
                        intent_epoch: 0,
                        transport: Some("in_process".into()),
                        payload_json: "{}".into(),
                        reconcile_deadline: None,
                    },
                    now,
                )
                .unwrap();
        }
        rt.store
            .settle_intent("patch-two", 0, &IntentOutcome::OutcomeUnknown, now)
            .unwrap();
        rt.refresh_health_store_snapshot(now);
        let cosmetic_only = rt.domain_health();
        assert_eq!(cosmetic_only.status, HealthStatus::Ok);
        let cosmetic_metrics = cosmetic_only.metrics.unwrap();
        assert_eq!(cosmetic_metrics["sentPendingCritical"], json!(0));
        assert_eq!(cosmetic_metrics["sentPendingCosmetic"], json!(1));
        assert_eq!(cosmetic_metrics["outcomeUnknownCosmetic"], json!(1));

        // Older than the 120s age floor: a YOUNG unsettled intent is routine transit and
        // must not degrade health; a held one is a delivery backlog.
        rt.store
            .record_intent(
                &RecordIntentInput {
                    effect_id: "notify-critical".into(),
                    task_id: None,
                    effect_type: "notify_parent".into(),
                    target_session: Some("ses_parent".into()),
                    owner_provider: "prov_pruned".into(),
                    intent_epoch: 0,
                    transport: Some("in_process".into()),
                    payload_json: "{}".into(),
                    reconcile_deadline: None,
                },
                now - 121_000,
            )
            .unwrap();
        rt.refresh_health_store_snapshot(now);
        let critical = rt.domain_health();
        assert_eq!(critical.status, HealthStatus::Degraded);
        let critical_metrics = critical.metrics.unwrap();
        assert_eq!(critical_metrics["sentPendingCritical"], json!(1));
        assert_eq!(critical_metrics["sentPendingCosmetic"], json!(1));
        assert_eq!(critical_metrics["outcomeUnknownCosmetic"], json!(1));

        let status = rt.dispatch("manager.status", json!({})).await.unwrap();
        assert_eq!(status["sentPendingCritical"], json!(1));
        assert_eq!(status["sentPendingCosmetic"], json!(1));
        assert_eq!(status["outcomeUnknownCritical"], json!(0));
        assert_eq!(status["outcomeUnknownCosmetic"], json!(1));
    }

    #[test]
    fn account_wait_holds_do_not_age_into_unknown_delivery_backlog() {
        use prefrontal_core::effects::{store::EffectStore, types::RecordIntentInput};
        use subc_client_rs::HealthStatus;
        let now = now_ms();
        for status in ["sent_pending", "outcome_unknown"] {
            for (retry_at, legacy) in [
                (now + 8 * 24 * 60 * 60_000, false),
                (now + 8 * 24 * 60 * 60_000, true),
                (now - CRITICAL_UNSETTLED_AGE_FLOOR_MS - 1, false),
                (now - CRITICAL_UNSETTLED_AGE_FLOOR_MS - 1, true),
            ] {
                let rt = runtime();
                let created_at = now - 12 * 60 * 60_000;
                let input = RecordIntentInput {
                    effect_id: "routing-wait-health".into(),
                    task_id: None,
                    effect_type: "prompt_session".into(),
                    target_session: Some("session".into()),
                    owner_provider: BROCA_SUBSTRATE_OWNER.into(),
                    intent_epoch: 0,
                    transport: None,
                    payload_json: "{}".into(),
                    reconcile_deadline: None,
                };
                let wait = json!({"code":"account_pool_exhausted","routingWait":{"reason":"account_pool_exhausted","retry_at":retry_at,"deadline":i64::MAX}}).to_string();
                rt.store
                    .record_routing_retry_effect(
                        &input,
                        "account_pool_exhausted",
                        &wait,
                        retry_at,
                        created_at,
                    )
                    .unwrap();
                rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
                    .unwrap()
                    .execute(
                        "UPDATE effect_intent SET status=?2,hold_reason=CASE WHEN ?3 THEN NULL ELSE hold_reason END,hold_recheck_at=CASE WHEN ?3 THEN NULL ELSE hold_recheck_at END WHERE effect_id=?1",
                        rusqlite::params![input.effect_id, status, legacy],
                    )
                    .unwrap();
                // Read the actual store query used by refresh_health_store_snapshot,
                // not a separately constructed row with a matching age calculation.
                let rows = rt.store.list_unsettled_critical_intents().unwrap();
                assert!(rows.is_empty());
                rt.refresh_health_store_snapshot(now);
                let health = rt.domain_health_at(now);
                assert_eq!(
                    health.status,
                    HealthStatus::Ok,
                    "{status} retry_at={retry_at}"
                );
                let metrics = health.metrics.unwrap();
                assert_eq!(metrics["criticalUnsettledPastFloor"], json!(0));
                assert_eq!(metrics["criticalUnsettledIntents"], json!([]));
                assert_eq!(metrics["outcomeUnknownIntents"], json!(0));
                if retry_at <= now {
                    rt.store
                        .release_routing_effect_hold(&input.effect_id, 0, now)
                        .unwrap();
                    rt.refresh_health_store_snapshot(now);
                    let health = rt.domain_health_at(now);
                    assert_eq!(health.status, HealthStatus::Degraded);
                    let detail = health.detail.unwrap();
                    assert!(detail.contains("1 critical unsettled intents past the 120s floor"));
                    assert!(detail.contains(if status == "sent_pending" {
                        "1 sent_pending + 0 outcome_unknown"
                    } else {
                        "0 sent_pending + 1 outcome_unknown"
                    }));
                }
            }
        }
    }

    #[test]
    fn ordinary_future_reconcile_backoff_still_counts_as_delivery_backlog() {
        use prefrontal_core::effects::{store::EffectStore, types::RecordIntentInput};
        use subc_client_rs::HealthStatus;
        let now = now_ms();
        for error in [
            None,
            Some("not valid JSON"),
            Some(r#"{"code":"transport_error"}"#),
        ] {
            let rt = runtime();
            rt.store
                .record_intent(
                    &RecordIntentInput {
                        effect_id: "ordinary-backoff".into(),
                        task_id: None,
                        effect_type: "prompt_session".into(),
                        target_session: None,
                        owner_provider: "missing-host".into(),
                        intent_epoch: 0,
                        transport: None,
                        payload_json: "{}".into(),
                        reconcile_deadline: None,
                    },
                    now - CRITICAL_UNSETTLED_AGE_FLOOR_MS - 1,
                )
                .unwrap();
            rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap().execute(
                "UPDATE effect_intent SET next_reconcile_at=?2,error_json=?3 WHERE effect_id=?1",
                rusqlite::params!["ordinary-backoff", now+6*60*60_000,error]).unwrap();
            rt.refresh_health_store_snapshot(now);
            let health = rt.domain_health_at(now);
            assert_eq!(
                health.status,
                HealthStatus::Degraded,
                "ordinary backoff must not hide a stuck dispatch: {error:?}"
            );
            assert_eq!(
                health.metrics.unwrap()["criticalUnsettledPastFloor"],
                json!(1)
            );
        }
    }

    #[test]
    fn reconcile_exhaustion_terminalizes_and_clears_health_backlog() {
        use prefrontal_core::effects::store::EffectStore;
        use prefrontal_core::effects::types::{EffectStatus, RecordIntentInput};
        use subc_client_rs::HealthStatus;

        let rt = runtime();
        let now = now_ms();
        rt.store
            .record_intent(
                &RecordIntentInput {
                    effect_id: "abort-reconcile-exhausted".into(),
                    task_id: None,
                    effect_type: "abort_session".into(),
                    target_session: Some("ses_dead".into()),
                    owner_provider: "prov_missing".into(),
                    intent_epoch: 0,
                    transport: Some("in_process".into()),
                    payload_json: "{}".into(),
                    reconcile_deadline: None,
                },
                now - CRITICAL_UNSETTLED_AGE_FLOOR_MS - 1,
            )
            .unwrap();
        for _ in 0..ReconcileBackoff::default().max_attempts {
            rt.store
                .bump_reconcile("abort-reconcile-exhausted", now)
                .unwrap();
        }
        rt.refresh_health_store_snapshot(now);
        assert_eq!(rt.domain_health_at(now).status, HealthStatus::Degraded);

        let intent = rt
            .store
            .get_intent("abort-reconcile-exhausted")
            .unwrap()
            .unwrap();
        let action = decide_reconcile(
            &intent,
            &ReconcileProbe::Unresolved,
            now,
            &ReconcileBackoff::default(),
        );
        assert_eq!(
            apply_action(rt.store.as_ref(), &intent, action, now).unwrap(),
            ReconcileStep::Resolved
        );

        let terminal = rt
            .store
            .get_intent("abort-reconcile-exhausted")
            .unwrap()
            .unwrap();
        assert_eq!(terminal.status, EffectStatus::Terminal);
        assert_eq!(
            terminal.terminal_reason.as_deref(),
            Some("reconcile_exhausted")
        );
        assert_eq!(terminal.settled_at, Some(now));
        rt.refresh_health_store_snapshot(now);
        let health = rt.domain_health_at(now);
        assert_eq!(health.status, HealthStatus::Ok);
        assert_eq!(
            health.metrics.unwrap()["criticalUnsettledPastFloor"],
            json!(0)
        );
    }

    fn room_member(id: &str, role: RoomMemberRole, route: Option<&str>) -> RoomMemberRecord {
        RoomMemberRecord {
            room_id: "rm_test".to_string(),
            identity: RoomIdentity::new("opencode", id),
            agent_id: None,
            display_name: None,
            role,
            rsvp: prefrontal_core::rooms::types::RoomRsvp::Accepted,
            ack_cursor: 0,
            signal_watermark: 0,
            served_seq: 0,
            last_route: route.map(str::to_string),
            created_at: 1,
            updated_at: 1,
        }
    }

    fn room_snapshot(members: Vec<RoomMemberRecord>) -> RoomSnapshot {
        RoomSnapshot {
            room: prefrontal_core::rooms::types::RoomRecord {
                room_id: "rm_test".to_string(),
                mode: RoomKind::Meeting,
                join_policy: prefrontal_core::rooms::types::JoinPolicy::InviteOnly,
                title: "Test room".to_string(),
                created_by: RoomIdentity::new("opencode", "chair"),
                state: prefrontal_core::rooms::types::RoomState::Active,
                is_primary: false,
                agenda_json: None,
                min_quorum: 1,
                start_deadline_at: 10,
                entry_grace_ms: 10,
                stage_timeout_ms: 10,
                adjourn_deadline_ms: 10,
                max_meeting_lifetime_ms: 10,
                start_policy: prefrontal_core::rooms::types::StartPolicy::StartWithout,
                created_at: 1,
                updated_at: 1,
                state_changed_at: 1,
                starting_at: Some(1),
                meeting_started_at: Some(1),
                adjourn_deadline_anchor_at: Some(1),
            },
            members,
            entered_members: Vec::new(),
            head_seq: 0,
            board: std::collections::BTreeMap::new(),
            stage: None,
            lease_generation: 0,
            open_poll: None,
            raise_queue: Vec::new(),
            minutes: None,
            unserved_at_adjourn: Vec::new(),
        }
    }

    fn room_event(seq: i64, kind: RoomEventKind) -> RoomEventRecord {
        RoomEventRecord {
            deliver: None,
            room_id: "rm_test".to_string(),
            seq,
            kind,
            author: prefrontal_core::rooms::types::RoomEventAuthor::member(&RoomIdentity::new(
                "opencode", "chair",
            )),
            lane: None,
            body: json!({}),
            created_at: seq,
        }
    }

    #[tokio::test]
    async fn invite_notice_routes_to_invitee_scope_with_valid_id() {
        let rt = runtime();
        // The invitee's home scope is known through the primary-session
        // registry's strong session identity; the caller lives in a different
        // project.
        rt.store
            .upsert_primary_session_evidence_with_project_identity(
                "ses_invitee",
                "/tmp/invitee-project",
                &prefrontal_core_store::ProjectIdentitySnapshot::new(
                    ("/tmp/invitee-project").to_string(),
                    "fixture-project",
                    false,
                    None,
                )
                .unwrap(),
                1,
            )
            .unwrap();
        let mut invite = room_event(2, RoomEventKind::Invite);
        invite.body = json!({
            "target": { "harness": "opencode", "sessionId": "ses_invitee" }
        });
        let snapshot = room_snapshot(vec![
            room_member("chair", RoomMemberRole::Chair, None),
            room_member("ses_invitee", RoomMemberRole::Member, None),
        ]);
        rt.rooms.enqueue_room_invite_notices(
            &RoomIdentity::new("opencode", "chair"),
            &snapshot,
            &[invite],
        );
        let messages = rt
            .store
            .list_messages_for_project("fixture-project")
            .unwrap();
        let notice = messages
            .iter()
            .find(|message| message.to_session_id == "ses_invitee")
            .expect("invite notice enqueued (id charset must be valid: raw ids with colons were rejected silently)");
        // Routed to the INVITEE's scope: filed under the caller's directory the
        // directory-scoped inbox sweep never shows it to a cross-project invitee.
        assert_eq!(notice.to_directory, "/tmp/invitee-project");
        assert!(
            notice
                .id
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-'),
            "id must satisfy the peer-message charset: {}",
            notice.id
        );
    }

    #[test]
    fn invite_notice_resolves_a_stable_member_at_enqueue_time() {
        use prefrontal_core_store::agent_registry::{
            AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
        };

        let rt = runtime();
        let machine = rt.store.ensure_local_machine_binding().unwrap();
        let agent = rt
            .store
            .create_agent_row(&CreateAgentRow {
                name: "Rotated Invitee".to_string(),
                tag: "rotated-invitee".to_string(),
                role: AgentRole::Assistant,
                project_id: None,
                workspace_id: None,
                persona_ref: None,
                residence: AgentResidence {
                    machine_id: machine.machine_id,
                    harness: ResidenceHarness::OpenCode,
                    address_json:
                        r#"{"server":"local","session":"ses_after_rotation","version":1}"#
                            .to_string(),
                    epoch: 1,
                    state: ResidenceState::Live,
                },
                created_at_ms: 1,
            })
            .unwrap();
        rt.store
            .upsert_primary_session_evidence_with_project_identity(
                "ses_after_rotation",
                "/tmp/rotated-invitee",
                &ProjectIdentitySnapshot::new(
                    "/tmp/rotated-invitee",
                    "fixture-project",
                    false,
                    None,
                )
                .unwrap(),
                1,
            )
            .unwrap();
        let mut invite = room_event(2, RoomEventKind::Invite);
        invite.body = json!({
            "target": { "harness": "opencode", "sessionId": "ses_before_rotation" }
        });
        let mut invitee = room_member("ses_before_rotation", RoomMemberRole::Member, None);
        invitee.agent_id = Some(agent.agent_id);
        let snapshot = room_snapshot(vec![
            room_member("chair", RoomMemberRole::Chair, None),
            invitee,
        ]);
        rt.rooms.enqueue_room_invite_notices(
            &RoomIdentity::new("opencode", "chair"),
            &snapshot,
            &[invite],
        );
        assert!(rt
            .store
            .list_messages_for_project("fixture-project")
            .unwrap()
            .iter()
            .any(|message| message.to_session_id == "ses_after_rotation"));
    }

    #[test]
    fn operator_removal_queues_one_low_urgency_notice_for_the_removed_agent() {
        use prefrontal_core_store::agent_registry::{
            AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
        };

        let rt = runtime();
        let machine = rt.store.ensure_local_machine_binding().unwrap();
        let agent = rt
            .store
            .create_agent_row(&CreateAgentRow {
                name: "Removed Scout".to_string(),
                tag: "removed-scout".to_string(),
                role: AgentRole::Assistant,
                project_id: None,
                workspace_id: None,
                persona_ref: None,
                residence: AgentResidence {
                    machine_id: machine.machine_id,
                    harness: ResidenceHarness::OpenCode,
                    address_json: r#"{"server":"local","session":"ses_removed","version":1}"#
                        .to_string(),
                    epoch: 1,
                    state: ResidenceState::Live,
                },
                created_at_ms: 1,
            })
            .unwrap();
        rt.store
            .upsert_primary_session_evidence_with_project_identity(
                "ses_removed",
                "/tmp/removed-scout",
                &ProjectIdentitySnapshot::new("/tmp/removed-scout", "fixture-project", false, None)
                    .unwrap(),
                1,
            )
            .unwrap();
        let author = prefrontal_core::rooms::types::RoomEventAuthor::member(&RoomIdentity::new(
            "opencode",
            "ses_removed",
        ));
        let mut removal = room_event(3, RoomEventKind::Leave);
        removal.author = author.clone();
        removal.body = json!({
            "reason": prefrontal_core_store::REMOVED_BY_OPERATOR_REASON,
            "memberKey": {"agent_id": agent.agent_id},
        });
        // A voluntary leave by the same agent tells it nothing.
        let mut voluntary = room_event(2, RoomEventKind::Leave);
        voluntary.author = author;
        voluntary.body = json!({"memberKey": {"agent_id": agent.agent_id}});
        let snapshot = room_snapshot(vec![room_member("chair", RoomMemberRole::Chair, None)]);
        let notices = || {
            rt.store
                .list_messages_for_project("fixture-project")
                .unwrap()
                .into_iter()
                .filter(|message| message.to_session_id == "ses_removed")
                .collect::<Vec<_>>()
        };
        rt.rooms
            .enqueue_room_removal_notices(&snapshot, &[voluntary.clone()]);
        assert!(notices().is_empty());
        rt.rooms
            .enqueue_room_removal_notices(&snapshot, &[voluntary, removal.clone()]);
        // A redelivered announcement enqueues nothing new.
        rt.rooms.enqueue_room_removal_notices(&snapshot, &[removal]);
        let notices = notices();
        assert_eq!(notices.len(), 1, "{notices:?}");
        let notice = &notices[0];
        assert_eq!(notice.urgency, PeerMessageUrgency::Low);
        assert_eq!(
            notice.from_session_id,
            prefrontal_core_store::operator_identity().session_id
        );
        assert_eq!(
            notice.body,
            "The user removed you from room 'Test room' (rm_test). You get no more posts or wakes from it."
        );
    }

    fn room_hint_key_has_external_session(key: &RoomHintKey, session_id: &str) -> bool {
        matches!(
            &key.member,
            RoomHintMemberKey::External(identity) if identity.session_id == session_id
        )
    }

    #[test]
    fn rotated_member_hint_and_wake_address_use_the_stable_agent_key() {
        use prefrontal_core_store::agent_registry::{
            AgentResidence, CreateAgentRow, ResidenceState,
        };

        let rt = runtime();
        let binding = rt.store.ensure_local_machine_binding().unwrap();
        let original = RoomIdentity::new("opencode", "stable-room-session-a");
        let agent_id = rt
            .store
            .create_agent_row(&CreateAgentRow {
                name: "Stable Room Member".into(),
                tag: "room test".into(),
                role: AgentRole::Assistant,
                project_id: None,
                workspace_id: None,
                persona_ref: None,
                residence: AgentResidence {
                    machine_id: binding.machine_id,
                    harness: ResidenceHarness::OpenCode,
                    address_json:
                        r#"{"server":"rooms-test","session":"stable-room-session-a","version":1}"#
                            .into(),
                    epoch: 0,
                    state: ResidenceState::Live,
                },
                created_at_ms: 1,
            })
            .unwrap()
            .agent_id;
        let mut input = CreateRoomInput::meeting("stable room", Vec::new());
        input.room_id = Some("rm_test".into());
        input.min_quorum = Some(1);
        input.chair_agent_id = Some(agent_id.clone());
        input.chair_last_route =
            Some(json!({ "channel": 7, "callerDirectory": "/tmp" }).to_string());
        input.now = Some(1);
        let snapshot = prefrontal_core_store::bus_outbox::with_room_caller(&original, || {
            rt.store.create_room(&original, &input)
        })
        .unwrap();
        rt.rooms
            .record_room_hints(&snapshot, &[room_event(7, RoomEventKind::Post)])
            .unwrap();
        assert!(rt
            .rooms
            .room_hints_for_tests()
            .lock()
            .unwrap()
            .keys()
            .any(|key| key.member == RoomHintMemberKey::Agent(agent_id.clone())));

        let rotated = RoomIdentity::new("opencode", "stable-room-session-b");
        rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
            .unwrap()
            .execute(
                "UPDATE agent SET residence_address_json=?2 WHERE agent_id=?1",
                rusqlite::params![
                    agent_id,
                    r#"{"server":"rooms-test","session":"stable-room-session-b","version":1}"#
                ],
            )
            .unwrap();
        assert_eq!(
            rt.store
                .find_live_agent_id_by_residence_session("opencode", &rotated.session_id)
                .unwrap(),
            Some(agent_id.clone())
        );
        assert_eq!(
            rt.rooms
                .room_hint_key_for_tests(&rotated, "rm_test")
                .unwrap()
                .member,
            RoomHintMemberKey::Agent(agent_id.clone())
        );
        let key = rt
            .rooms
            .room_hint_key_for_tests(&rotated, "rm_test")
            .unwrap();
        assert_eq!(
            rt.rooms
                .room_hints_for_tests()
                .lock()
                .unwrap()
                .get(&key)
                .unwrap()
                .seq,
            7
        );
    }

    /// Retirement must resolve the member before choosing the stable hint key;
    /// a store failure cannot safely retire a guessed external key.
    #[test]
    fn room_hint_retirement_fails_on_member_resolution_error() {
        use prefrontal_core_store::agent_registry::{
            AgentResidence, CreateAgentRow, ResidenceState,
        };

        let rt = runtime();
        let binding = rt.store.ensure_local_machine_binding().unwrap();
        let chair = RoomIdentity::new("opencode", "hint-wait-error-session");
        let agent_id = rt
            .store
            .create_agent_row(&CreateAgentRow {
                name: "Hint Wait Member".into(),
                tag: "room test".into(),
                role: AgentRole::Assistant,
                project_id: None,
                workspace_id: None,
                persona_ref: None,
                residence: AgentResidence {
                    machine_id: binding.machine_id,
                    harness: ResidenceHarness::OpenCode,
                    address_json:
                        r#"{"server":"rooms-test","session":"hint-wait-error-session","version":1}"#
                            .into(),
                    epoch: 0,
                    state: ResidenceState::Live,
                },
                created_at_ms: 1,
            })
            .unwrap()
            .agent_id;
        let mut input = CreateRoomInput::meeting("hint wait room", Vec::new());
        input.chair_last_route = Some(json!({"channel":7,"callerDirectory":"/tmp"}).to_string());
        input.room_id = Some("rm_test".into());
        input.min_quorum = Some(1);
        input.chair_agent_id = Some(agent_id.clone());
        input.now = Some(1);
        let snapshot = prefrontal_core_store::bus_outbox::with_room_caller(&chair, || {
            rt.store.create_room(&chair, &input)
        })
        .unwrap();

        // Hide the membership table so member resolution fails in the store.
        let side = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        side.execute_batch("ALTER TABLE room_members RENAME TO room_members_hidden")
            .unwrap();
        assert!(rt.rooms.retire_room_hint(&chair, "rm_test", 1).is_err());
        side.execute_batch("ALTER TABLE room_members_hidden RENAME TO room_members")
            .unwrap();

        rt.rooms
            .record_room_hints(&snapshot, &[room_event(9, RoomEventKind::Post)])
            .unwrap();
        let key = rt.rooms.room_hint_key_for_tests(&chair, "rm_test").unwrap();
        assert_eq!(
            rt.rooms
                .room_hints_for_tests()
                .lock()
                .unwrap()
                .get(&key)
                .unwrap()
                .seq,
            9
        );
    }

    /// Channel targets depend only on the snapshot, so recording a batch of
    /// events resolves each member and each entered member once, and never
    /// while the hint map lock is held.
    #[test]
    fn channel_hint_recording_resolves_members_once_outside_the_hint_lock() {
        let rt = runtime();
        let route = json!({ "channel": 7, "callerDirectory": "/tmp" }).to_string();
        let members: Vec<RoomMemberRecord> = ["chair", "first", "second"]
            .into_iter()
            .map(|session| room_member(session, RoomMemberRole::Member, Some(&route)))
            .collect();
        let mut snapshot = room_snapshot(members.clone());
        snapshot.room.mode = RoomKind::Channel;
        snapshot.entered_members = members
            .iter()
            .map(|member| member.identity.clone())
            .collect();
        let events: Vec<RoomEventRecord> = (1..=4)
            .map(|seq| room_event(seq, RoomEventKind::Post))
            .collect();

        room_hint_resolution_probe::take();
        rt.rooms.record_room_hints(&snapshot, &events).unwrap();
        let (resolutions, under_hint_lock) = room_hint_resolution_probe::take();

        assert_eq!(rt.rooms.room_hints_for_tests().lock().unwrap().len(), 3);
        assert_eq!(
            resolutions, 6,
            "three members plus three entered members, independent of the event count"
        );
        assert_eq!(under_hint_lock, 0, "no store read runs under the hint lock");
    }

    #[test]
    fn room_hints_coalesce_per_member_room() {
        let rt = runtime();
        let route = json!({ "channel": 7, "callerDirectory": "/tmp" }).to_string();
        let snapshot = room_snapshot(vec![
            room_member("chair", RoomMemberRole::Chair, Some(&route)),
            room_member("member", RoomMemberRole::Member, Some(&route)),
        ]);
        rt.rooms
            .record_room_hints(
                &snapshot,
                &[
                    room_event(1, RoomEventKind::Post),
                    room_event(2, RoomEventKind::Post),
                ],
            )
            .unwrap();
        let hints = rt
            .rooms
            .room_hints_for_tests()
            .lock()
            .expect("room hints poisoned");
        assert_eq!(hints.len(), 2);
        assert!(hints.values().all(|hint| hint.seq == 2));
    }

    #[test]
    fn room_signal_hints_only_chair() {
        let rt = runtime();
        let route = json!({ "channel": 7, "callerDirectory": "/tmp" }).to_string();
        let snapshot = room_snapshot(vec![
            room_member("chair", RoomMemberRole::Chair, Some(&route)),
            room_member("member", RoomMemberRole::Member, Some(&route)),
        ]);
        rt.rooms
            .record_room_hints(&snapshot, &[room_event(3, RoomEventKind::Signal)])
            .unwrap();
        let hints = rt
            .rooms
            .room_hints_for_tests()
            .lock()
            .expect("room hints poisoned");
        assert_eq!(hints.len(), 1);
        assert!(hints
            .keys()
            .any(|key| room_hint_key_has_external_session(key, "chair")));
    }

    #[test]
    fn channel_hints_target_only_folded_presence_without_chair_special_case() {
        let rt = runtime();
        let route = json!({ "channel": 7, "callerDirectory": "/tmp" }).to_string();
        let chair = room_member("chair", RoomMemberRole::Chair, Some(&route));
        let present = room_member("present", RoomMemberRole::Member, Some(&route));
        let absent = room_member("absent", RoomMemberRole::Member, Some(&route));
        let mut snapshot = room_snapshot(vec![chair.clone(), present.clone(), absent]);
        snapshot.room.mode = RoomKind::Channel;
        snapshot.entered_members = vec![chair.identity.clone(), present.identity.clone()];

        rt.rooms
            .record_room_hints(&snapshot, &[room_event(3, RoomEventKind::Signal)])
            .unwrap();

        let hints = rt
            .rooms
            .room_hints_for_tests()
            .lock()
            .expect("room hints poisoned");
        assert_eq!(hints.len(), 2);
        assert!(hints
            .keys()
            .any(|key| room_hint_key_has_external_session(key, "chair")));
        assert!(hints
            .keys()
            .any(|key| room_hint_key_has_external_session(key, "present")));
        assert!(!hints
            .keys()
            .any(|key| room_hint_key_has_external_session(key, "absent")));
    }

    #[test]
    fn room_event_actionability_contract_covers_every_kind_for_wire_and_hints() {
        let cases = [
            (RoomEventKind::Invite, false, false),
            (RoomEventKind::Rsvp, false, false),
            (RoomEventKind::Joined, true, true),
            (RoomEventKind::Post, true, true),
            (RoomEventKind::StageGrant, false, true),
            (RoomEventKind::StageRelease, false, true),
            (RoomEventKind::AgendaAdvance, false, true),
            (RoomEventKind::Starting, false, true),
            (RoomEventKind::MeetingStarted, false, true),
            (RoomEventKind::Adjourn, true, true),
            (RoomEventKind::Minutes, false, true),
            (RoomEventKind::Cancelled, false, true),
            (RoomEventKind::Enter, true, true),
            (RoomEventKind::Leave, true, true),
            (RoomEventKind::Signal, true, true),
            (RoomEventKind::PollOpen, true, true),
            (RoomEventKind::PollVote, true, true),
            (RoomEventKind::PollClose, true, true),
            (RoomEventKind::BlockPost, false, true),
            (RoomEventKind::SeatFailed, false, true),
        ];
        let rt = runtime();
        let route = json!({ "channel": 7, "callerDirectory": "/tmp" }).to_string();

        for (index, (kind, channel_actionable, meeting_actionable)) in cases.into_iter().enumerate()
        {
            for (mode, expected) in [
                (RoomKind::Channel, channel_actionable),
                (RoomKind::Meeting, meeting_actionable),
                (RoomKind::Board, meeting_actionable),
            ] {
                rt.rooms
                    .room_hints_for_tests()
                    .lock()
                    .expect("room hints poisoned")
                    .clear();
                rt.rooms
                    .retired_room_hint_watermarks_for_tests()
                    .lock()
                    .expect("retired room hints poisoned")
                    .clear();
                let chair = room_member("chair", RoomMemberRole::Chair, Some(&route));
                let mut snapshot = room_snapshot(vec![chair.clone()]);
                snapshot.room.mode = mode;
                snapshot.entered_members = vec![chair.identity];
                let event = room_event((index + 1) as i64, kind);

                let wire_actionable = room_event_is_actionable_in_mode(mode, kind);
                assert_eq!(
                    wire_actionable,
                    expected,
                    "{} actionability changed for {} wire replies",
                    kind.as_str(),
                    mode.as_str()
                );
                rt.rooms.record_room_hints(&snapshot, &[event]).unwrap();
                let minted_hint = !rt
                    .rooms
                    .room_hints_for_tests()
                    .lock()
                    .expect("room hints poisoned")
                    .is_empty();
                assert_eq!(
                    minted_hint,
                    wire_actionable,
                    "{} diverged between {} wire actionability and hint minting",
                    kind.as_str(),
                    mode.as_str()
                );
            }
        }
    }

    #[test]
    fn room_read_or_ack_retires_hint() {
        let rt = runtime();
        let route = json!({ "channel": 7, "callerDirectory": "/tmp" }).to_string();
        let snapshot = room_snapshot(vec![room_member(
            "chair",
            RoomMemberRole::Chair,
            Some(&route),
        )]);
        rt.rooms
            .record_room_hints(&snapshot, &[room_event(4, RoomEventKind::Post)])
            .unwrap();
        assert_eq!(rt.rooms.outstanding_room_hint_count(), 1);
        rt.rooms
            .retire_room_hint(&RoomIdentity::new("opencode", "chair"), "rm_test", 4)
            .unwrap();
        assert_eq!(rt.rooms.outstanding_room_hint_count(), 0);
        assert_eq!(
            rt.rooms
                .room_hints_for_tests()
                .lock()
                .expect("room hints poisoned")
                .len(),
            0
        );
    }

    #[test]
    fn post_recorded_between_read_and_retirement_survives() {
        let rt = runtime();
        let route = json!({ "channel": 7, "callerDirectory": "/tmp" }).to_string();
        let snapshot = room_snapshot(vec![room_member(
            "chair",
            RoomMemberRole::Chair,
            Some(&route),
        )]);
        let chair = RoomIdentity::new("opencode", "chair");
        let served_watermark = 10;

        rt.rooms
            .record_room_hints(
                &snapshot,
                &[room_event(served_watermark + 1, RoomEventKind::Post)],
            )
            .unwrap();
        rt.rooms
            .retire_room_hint(&chair, "rm_test", served_watermark)
            .unwrap();

        let hints = rt
            .rooms
            .room_hints_for_tests()
            .lock()
            .expect("room hints poisoned");
        let surviving = hints.values().next().expect("newer hint must survive");
        assert_eq!(surviving.seq, served_watermark + 1);
        assert_eq!(surviving.retired_seq, served_watermark);
        drop(hints);
    }

    #[test]
    fn room_hint_retired_watermark_blocks_stale_delivery_and_keeps_newer() {
        let rt = runtime();
        let route = json!({ "channel": 7, "callerDirectory": "/tmp" }).to_string();
        let snapshot = room_snapshot(vec![room_member(
            "chair",
            RoomMemberRole::Chair,
            Some(&route),
        )]);
        let chair = RoomIdentity::new("opencode", "chair");

        rt.rooms.retire_room_hint(&chair, "rm_test", 4).unwrap();
        rt.rooms
            .record_room_hints(&snapshot, &[room_event(4, RoomEventKind::Post)])
            .unwrap();
        assert_eq!(rt.rooms.outstanding_room_hint_count(), 0);

        rt.rooms
            .record_room_hints(&snapshot, &[room_event(6, RoomEventKind::Post)])
            .unwrap();
        rt.rooms
            .record_room_hints(&snapshot, &[room_event(5, RoomEventKind::Post)])
            .unwrap();
        let hints = rt
            .rooms
            .room_hints_for_tests()
            .lock()
            .expect("room hints poisoned");
        let hint = hints
            .values()
            .find(|hint| hint.seq > hint.retired_seq)
            .expect("new event should be active");
        assert_eq!(
            hint.seq, 6,
            "older deliveries cannot overwrite a newer hint"
        );
    }

    #[test]
    fn durable_member_cursor_suppresses_stale_hints_after_restart() {
        let rt = runtime();
        let route = json!({ "channel": 7, "callerDirectory": "/tmp" }).to_string();
        let mut chair = room_member("chair", RoomMemberRole::Chair, Some(&route));
        chair.served_seq = 8;
        let snapshot = room_snapshot(vec![chair]);

        rt.rooms
            .record_room_hints(&snapshot, &[room_event(8, RoomEventKind::Post)])
            .unwrap();

        assert_eq!(rt.rooms.outstanding_room_hint_count(), 0);
        assert!(rt
            .rooms
            .room_hints_for_tests()
            .lock()
            .expect("room hints poisoned")
            .is_empty());
    }

    #[test]
    fn retired_hint_cap_evicts_the_oldest_watermark() {
        const CAP: usize = 1024;
        let rt = runtime();
        let oldest = RoomHintKey {
            member: RoomHintMemberKey::External(RoomIdentity::new("opencode", "oldest")),
            room_id: "rm_oldest".into(),
        };
        {
            let mut retired = rt
                .rooms
                .retired_room_hint_watermarks_for_tests()
                .lock()
                .expect("retired room hints poisoned");
            retired.insert(
                oldest.clone(),
                RetiredRoomHint {
                    seq: 1,
                    retired_at: 0,
                },
            );
            for index in 1..CAP {
                retired.insert(
                    RoomHintKey {
                        member: RoomHintMemberKey::External(RoomIdentity::new(
                            "opencode",
                            format!("member-{index}"),
                        )),
                        room_id: format!("rm-{index}"),
                    },
                    RetiredRoomHint {
                        seq: index as i64,
                        retired_at: index as u64 + 1,
                    },
                );
            }
        }

        rt.rooms
            .retire_room_hint(&RoomIdentity::new("opencode", "newest"), "rm-newest", 99)
            .unwrap();

        let retired = rt
            .rooms
            .retired_room_hint_watermarks_for_tests()
            .lock()
            .expect("retired room hints poisoned");
        assert_eq!(retired.len(), CAP);
        assert!(!retired.contains_key(&oldest));
        assert!(retired
            .keys()
            .any(|key| room_hint_key_has_external_session(key, "newest")));
    }

    #[test]
    fn mutation_proof_attempt_id_mint_is_injective_across_slug_identical_subjects() {
        // Slugging maps every non-alphanumeric subject character to '-', so keys
        // that differ only in a separator ('architecture contract' vs
        // 'architecture-contract') must not mint the SAME attempt id. Otherwise
        // the first request occupies the id and every later request stays pending.
        // Removing the subject fingerprint from consult_attempt_id reddens this test.
        let consult_id = "ct_00000000-0000-4000-8000-000000000111";
        let spaced = consult_attempt_id(
            consult_id,
            ConsultPhase::Merge,
            3,
            "search:semantic:architecture contract",
            1,
        );
        let hyphenated = consult_attempt_id(
            consult_id,
            ConsultPhase::Merge,
            3,
            "search:semantic:architecture-contract",
            1,
        );
        assert_ne!(
            spaced, hyphenated,
            "distinct subject keys that slug identically must mint distinct attempt ids"
        );
        // The mint stays deterministic so a successor (retry) mint rebuilds the
        // same id from the same subject key.
        assert_eq!(
            spaced,
            consult_attempt_id(
                consult_id,
                ConsultPhase::Merge,
                3,
                "search:semantic:architecture contract",
                1,
            )
        );
        // The slug stays in the id for human readability; the fingerprint is a
        // suffix, not a replacement.
        assert!(
            spaced.starts_with(&format!(
                "{consult_id}-merge-r3-search-semantic-architecture-contract"
            )),
            "attempt id must stay human-readable: {spaced}"
        );
    }

    #[tokio::test]
    async fn mutation_proof_slug_identical_merge_subjects_each_mint_their_own_attempt() {
        const CONSULT_ID: &str = "ct_00000000-0000-4000-8000-000000000111";
        const ROUND: i64 = 0;
        let subjects = [
            "search:semantic:architecture contract",
            "search:semantic:architecture-contract",
        ];
        let runtime = runtime();
        let mut now = merge_round_with_slug_identical_subjects_fixture(
            &runtime, CONSULT_ID, ROUND, subjects, 1_000,
        );

        // Mint both attempts exactly the way the merge drive does: id from
        // consult_attempt_id, row through the strict first-write store guard.
        let mut attempt_ids = Vec::new();
        for (index, subject) in subjects.iter().enumerate() {
            let attempt_id = consult_attempt_id(CONSULT_ID, ConsultPhase::Merge, ROUND, subject, 1);
            let payload = json!({"round": ROUND, "subject": subject}).to_string();
            let outcome = runtime
                .store
                .prepare_llm_attempt(
                    &PrepareLlmAttemptInput {
                        attempt_id: attempt_id.clone(),
                        consult_id: CONSULT_ID.to_string(),
                        phase: ConsultPhase::Merge,
                        round: ROUND,
                        subject_key: (*subject).to_string(),
                        attempt_n: 1,
                        input_evidence_watermark: 0,
                        payload_digest: payload_digest(&payload).unwrap(),
                        send_payload_json: payload,
                        registry_context_json: None,
                        session_id: format!("session-slug-collision-{index}"),
                        send_id: format!("send-slug-collision-{index}"),
                        next_action_at: now,
                    },
                    now,
                )
                .unwrap();
            assert!(
                matches!(outcome, WriteOnceOutcome::Inserted(_)),
                "subject '{subject}' must mint its own attempt, got {outcome:?}"
            );
            attempt_ids.push(attempt_id);
            now += 1;
        }
        assert_ne!(
            attempt_ids[0], attempt_ids[1],
            "slug-identical subjects must hold distinct attempt ids"
        );
        for (subject, attempt_id) in subjects.iter().zip(&attempt_ids) {
            let stored = runtime
                .store
                .get_llm_attempt(attempt_id)
                .unwrap()
                .unwrap_or_else(|| panic!("attempt {attempt_id} must exist"));
            assert_eq!(
                stored.subject_key, *subject,
                "each attempt row must carry its own subject key"
            );
        }
    }

    /// Serves a one-module AFT tool catalog over a loopback subc socket and
    /// points the runtime's connection file at it, so merge-gather prepares can
    /// pass the read-tool catalog check that normally requires a live daemon.
    pub(crate) async fn spawn_fake_aft_catalog_daemon(runtime: &ManagerRuntime) {
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let address = listener.local_addr().unwrap();
        let key = [0x5au8; 32];
        let daemon_id = [0x2cu8; 16];
        let conn_json = serde_json::to_vec(&json!({
            "schema": 1,
            "endpoints": [{ "host": "127.0.0.1", "port": address.port() }],
            "key": key.to_vec(),
            "daemon_id": daemon_id.to_vec(),
            "pid": std::process::id(),
            "daemon_ver": "0.46.0",
        }))
        .unwrap();
        std::fs::write(&runtime.core_ctx.connection_file, &conn_json).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(
                &runtime.core_ctx.connection_file,
                std::fs::Permissions::from_mode(0o600),
            )
            .unwrap();
        }
        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    return;
                };
                tokio::spawn(async move {
                    if subc_transport::authenticate_server(
                        &mut stream,
                        &key,
                        &daemon_id,
                        "test",
                        Duration::from_secs(5),
                    )
                    .await
                    .is_err()
                    {
                        return;
                    }
                    let modules = json!([{
                        "module_id": "aft-fake-catalog",
                        "control_ops": [],
                        "roles": [{
                            "role": "tool_provider",
                            "identity_scope": [],
                            "concurrency": "module_managed",
                            "emits_push": false,
                            "sub_supervises": false,
                            "tools": [
                                { "name": "read", "description": "read", "execution_mode":"pure", "schema": {"type": "object"} },
                                { "name": "search", "description": "search", "execution_mode":"pure", "schema": {"type": "object"} },
                            ],
                        }],
                    }]);
                    let body = serde_json::to_vec(&json!({ "op":"catalog.list", "generation":1, "subc_ops":["catalog.list"], "modules": modules })).unwrap();
                    loop {
                        let Ok(Some(frame)) = read_frame(&mut stream).await else {
                            return;
                        };
                        if frame.header.ty != FrameType::Request {
                            continue;
                        }
                        let Ok(response) = Frame::build(
                            FrameType::Response,
                            Flags::new(false, Priority::Passive, false),
                            0,
                            0,
                            frame.header.corr,
                            body.clone(),
                        ) else {
                            return;
                        };
                        if write_frame(&mut stream, &response).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
    }
}

/// The `work show` line for a consult or campaign whose drive is holding a
/// configuration pin until the time routing named, read from the consult's
/// stored routing wait. `None` for no wait or any other kind of wait.
pub fn pinned_route_hold_message(routing_wait_json: Option<&str>) -> Option<String> {
    crate::routing_wait::RoutingWait::from_error_json(routing_wait_json)
        .filter(|wait| wait.pinned_route.is_some())
        .map(|wait| wait.message())
}

#[cfg(test)]
mod provider_message_tests {
    use super::*;

    #[test]
    fn provider_message_extracts_the_inner_error_and_applies_wake_bounds() {
        let specimen = json!({
            "code": "request_invalid",
            "provider": {
                "class": "permanent",
                "message": "400: {\"error\":{\"message\":\"The compiled grammar is too large, which would cause performance issues. Simplify your tool schemas or reduce the number of strict tools.\"}}",
                "status": 400,
            }
        });
        assert_eq!(
            provider_message_from_error_json(Some(&specimen.to_string())).as_deref(),
            Some(
                "The compiled grammar is too large, which would cause performance issues. Simplify your tool schemas or reduce the number of strict tools."
            )
        );

        let untrusted =
            json!({"provider":{"message":"400: {\"message\":\"<tag>\\nbody > tail\"}"}});
        assert_eq!(
            provider_message_from_error(&untrusted).as_deref(),
            Some("‹tag› body › tail")
        );
        let long = sanitize_provider_message(&"x".repeat(400));
        assert_eq!(long.chars().count(), 300);
        assert!(long.ends_with("..."));

        let raw = json!({"provider":{"message":"plain provider message"}});
        assert_eq!(
            provider_message_from_error(&raw).as_deref(),
            Some("plain provider message")
        );
    }

    #[test]
    fn merge_error_appends_the_provider_message_from_attempt_error_json() {
        let error = json!({
            "code": "request_invalid",
            "provider": {
                "class": "permanent",
                "message": "400: {\"error\":{\"message\":\"The compiled grammar is too large.\"}}",
                "status": 400,
            }
        });
        assert_eq!(
            spec_merge_attempt_error(Some(&error.to_string())),
            "request_invalid: provider: The compiled grammar is too large."
        );
    }
}

#[cfg(test)]
mod host_scope_registration_tests;

#[cfg(test)]
mod runner_transcript_page_tests {
    use super::*;

    crate::runtime_tests::runner::llm_runner_consumer::llm_runner_consumer_manager_runner_transcript_page_tests_helpers!();
    crate::runtime_tests::runner::llm_runner_consumer::llm_runner_consumer_manager_runner_transcript_page_tests_items!();
}
use prefrontal_base::manager_runtime::cadence;
pub mod tool_provider;
#[cfg(test)]
mod review_persona_three_inventory_tests {
    use super::*;
    #[test]
    fn review_internal_catalog_admits_real_gather_read_tool() {
        // HOME is process-wide and a persona resolution scope derives from it;
        // every test that swaps it holds the one crate lock.
        let _home_guard = crate::knowhow::TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let scratch = prefrontal_test_support::ScratchDir::new("review-three-inventory");
        let root = scratch.path().to_path_buf();
        let old_home = std::env::var_os("HOME");
        let home = root.join("home");
        std::fs::create_dir_all(&home).unwrap();
        std::env::set_var("HOME", &home);
        let store = Arc::new(
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "review-internal-inventory",
                root.join("store.db").to_string_lossy(),
            ))
            .unwrap(),
        );
        let runtime = ManagerRuntime::new_for_tests(
            store,
            root.join("conn.json"),
            root.join("store.db"),
            root.clone(),
        );
        let result = runtime.resolve_role_material_for_dispatch(
            "sidekick.gather",
            "sidekick.gather",
            "openai",
            "gpt-5",
            None,
            &["read"],
            &root,
            "lane:review-internal-inventory",
            30,
            0,
        );
        println!("gather with real read permission={result:?}");
        if let Some(home) = old_home {
            std::env::set_var("HOME", home);
        } else {
            std::env::remove_var("HOME");
        }
        assert!(
            result.is_ok(),
            "the executor catalog must include the AFT read tool actually supplied to gather"
        );
    }
}

#[path = "agent_facts/runtime.rs"]
pub mod facts_runtime;

#[cfg(test)]
#[path = "push_payload_manager_tests.rs"]
mod push_payload_manager_tests;

#[cfg(test)]
mod lock_recovery_tests {
    use super::*;

    fn poison<T: Send + 'static>(lock: &Arc<Mutex<T>>) {
        let held = Arc::clone(lock);
        assert!(std::thread::spawn(move || {
            let _guard = held.lock().unwrap();
            panic!("intentional session-family poison");
        })
        .join()
        .is_err());
        assert!(lock.is_poisoned());
    }

    // These cases exercise a process-lifetime latch; nextest isolates each case.

    #[test]
    fn candidacy_poison_is_a_named_refusal() {
        let runtime = tests::runtime();
        poison(&runtime.work.candidacy);
        let error = runtime.status().unwrap_err();
        assert_eq!(error.code, "lock_poisoned");
        assert!(error.message.contains(crate::lock_recovery::FAMILY));
        assert!(error.message.contains("candidacy"));
        assert_eq!(
            runtime.domain_health().status,
            subc_client_rs::HealthStatus::Failing
        );
    }
}

#[cfg(test)]
pub(crate) use crate::spec::SPEC_DRAFT_MAX_BYTES;
#[cfg(test)]
pub(crate) use crate::spec::SPEC_REFIRE_RULINGS_SECTION;

use crate::schedule_driver_contract::DerivedRecoveryDriver;

#[cfg(test)]
mod wake_runtime_tests {
    macro_rules! wake_external_events_manager_tests_items {
    () => {

#[test]
    fn direct_replies_address_parent_authors_and_top_level_posts_do_not() {
        // A channel reply addresses its immediate parent author and records the
        // thread root for notice grouping. A plain root post addresses nobody.
        use cortexkit_role_agent_inbox::post::Attention;
        use prefrontal_core::rooms::{
            CreateRoomInput, JoinPolicy, RoomIdentity, RoomInviteeInput, RoomKind,
            RoomMemberRole, RoomPostInput,
        };
        use prefrontal_core_store::agent_registry::{
            AgentResidence, CreateAgentRow, ResidenceState,
        };

        let runtime = runtime();
        let binding = runtime.store.ensure_local_machine_binding().unwrap();
        let make_agent = |name: &str| {
            runtime
                .store
                .create_agent_row(&CreateAgentRow {
                    name: name.to_owned(),
                    tag: name.to_ascii_lowercase(),
                    role: AgentRole::Head,
                    project_id: Some(format!("thread-{name}")),
                    workspace_id: None,
                    persona_ref: None,
                    residence: AgentResidence {
                        machine_id: binding.machine_id.clone(),
                        harness: ResidenceHarness::OpenCode,
                        address_json: format!(
                            r#"{{"server":"thread","session":"{name}","version":1}}"#
                        ),
                        epoch: 0,
                        state: ResidenceState::Live,
                    },
                    created_at_ms: 1000,
                })
                .unwrap()
        };
        let chair = make_agent("THREADCHAIR");
        let alpha = make_agent("THREADALPHA");
        let beta = make_agent("THREADBETA");
        let invitee = |agent: &prefrontal_core_store::agent_registry::AgentRow| RoomInviteeInput {
            identity: RoomIdentity::new("opencode", &agent.name),
            agent_id: Some(agent.agent_id.clone()),
            display_name: Some(agent.name.clone()),
            role: RoomMemberRole::Member,
            last_route: None,
        };
        let mut create = CreateRoomInput::meeting("thread-room", vec![invitee(&alpha), invitee(&beta)]);
        create.room_id = Some("thread-room".into());
        create.mode = RoomKind::Channel;
        create.join_policy = JoinPolicy::InviteOnly;
        create.chair_agent_id = Some(chair.agent_id.clone());
        create.now = Some(2000);
        let chair_identity = RoomIdentity::new("opencode", "THREADCHAIR");
        let alpha_identity = RoomIdentity::new("opencode", "THREADALPHA");
        let beta_identity = RoomIdentity::new("opencode", "THREADBETA");
        prefrontal_core_store::bus_outbox::with_room_caller(&chair_identity, || runtime.store.create_room(&chair_identity, &create)).unwrap();
        for (identity, now) in [(&alpha_identity, 3_000), (&beta_identity, 4_000)] {
            runtime
                .store
                .enter_with_events(
                    "thread-room",
                    identity,
                    &prefrontal_core::rooms::EnterRoomInput {
                        last_route: None,
                        send_id: None,
                        now: Some(now),
                    },
                )
                .unwrap();
        }
        let post = |author: &RoomIdentity, text: &str, reply_to_seq: Option<i64>, now: i64| {
            runtime
                .store
                .post_with_events(
                    "thread-room",
                    author,
                    &RoomPostInput {
                        text: text.into(),
                        reply_to_seq,
                        lease_generation: None,
                        send_id: Some(format!("send-{now}")),
                        now: Some(now),
                    },
                )
                .unwrap()
        };
        let opener = post(&alpha_identity, "starting a thread", None, 10_000).events.last().unwrap().seq;
        post(&beta_identity, "replying in the thread", Some(opener), 11_000);
        let top_level = post(&beta_identity, "an unrelated top-level post", None, 14_000).events.last().unwrap().seq;

        // Each member that must look at the room again holds one pending fold
        // item, at the newest post they received. The item's attention is the
        // producer's answer to whether a post in it addresses the member: wake
        // starts a turn, ride waits for the member's next one.
        // `newest` is the last post the member received: an author is never
        // sent their own post, so beta's fold stops at alpha's opener.
        let room_item = |agent_id: &str, newest: i64| {
            let mut items = runtime
                .store
                .inbox_pending_items(&prefrontal_core_store::inbox::InboxTarget::Head(
                    agent_id.to_owned(),
                ))
                .unwrap()
                .into_iter()
                .filter(|item| item.family == "room_post")
                .collect::<Vec<_>>();
            assert_eq!(items.len(), 1, "{agent_id} keeps one pending room fold item");
            let item = items.remove(0);
            assert_eq!(
                item.source["room_fold"]["generation"].as_i64(),
                Some(newest),
                "{agent_id}'s fold runs to the newest post it received"
            );
            item.notice.attention
        };
        // The reply answers alpha's post, so alpha is claimed for it even
        // though a later post added nothing for them.
        assert_eq!(
            room_item(&alpha.agent_id, top_level),
            Attention::Wake,
            "the reply's immediate parent belongs to alpha"
        );
        // The chair wrote none of these posts, and the top-level post addresses
        // nobody, so both only ride along: no turn starts for them.
        assert_eq!(
            room_item(&chair.agent_id, top_level),
            Attention::Ride,
            "the chair is not the reply's immediate parent author"
        );
        assert_eq!(
            room_item(&beta.agent_id, opener),
            Attention::Ride,
            "a member is never sent their own posts"
        );
    }

#[test]
    fn wake_agents_reuses_unchanged_rows_and_only_includes_gone_on_request() {
        use prefrontal_core_store::agent_registry::{
            AgentResidence, CreateAgentRow, ResidenceState,
        };

        let runtime = runtime();
        let binding = runtime.store.ensure_local_machine_binding().unwrap();
        let mut ids = Vec::new();
        for index in 0..3 {
            ids.push(
                runtime
                    .store
                    // Disposal releases the agent's name claim, so the agents
                    // are created together with one.
                    .claim_for_create(
                        &CreateAgentRow {
                            name: format!("Wake history agent {index}"),
                            tag: "wake-history".to_owned(),
                            role: AgentRole::Assistant,
                            project_id: None,
                            workspace_id: None,
                            persona_ref: None,
                            residence: AgentResidence {
                                machine_id: binding.machine_id.clone(),
                                harness: ResidenceHarness::OpenCode,
                                address_json: format!(
                                    r#"{{"server":"server","session":"wake-history-session-{index}","version":1}}"#
                                ),
                                epoch: 0,
                                state: ResidenceState::Live,
                            },
                            created_at_ms: 1,
                        },
                        None,
                    )
                    .unwrap()
                    .agent_id,
            );
        }
        for gone in &ids[1..] {
            runtime.store.dispose_agent(gone, 2).unwrap();
        }
        let listed = |include_gone| {
            let rows = runtime.wake_agents(include_gone).unwrap();
            let repeated = runtime.wake_agents(include_gone).unwrap();
            assert!(Arc::ptr_eq(&rows, &repeated));
            rows.iter()
                .map(|agent| (agent.agent_id.clone(), agent.terminal.is_some()))
                .collect::<Vec<_>>()
        };
        // The every-second consumer refresh lists live agents only; ended
        // agents are read just for durable cleanup.
        assert_eq!(listed(false), [(ids[0].clone(), false)]);
        let mut all = listed(true);
        all.sort();
        let mut expected = vec![
            (ids[0].clone(), false),
            (ids[1].clone(), true),
            (ids[2].clone(), true),
        ];
        expected.sort();
        assert_eq!(all, expected);
    }

/// Peer delivery no longer creates a legacy fire. Missing delivery context or
/// an unreadable source must leave its durable inbox item available for retry.
#[tokio::test]
async fn peer_delivery_failures_leave_the_inbox_item_pending() {
    use prefrontal_core_store::agent_registry::{AgentResidence, CreateAgentRow, ResidenceState};
    use prefrontal_core_store::inbox::{ActivityObservation, ClaimTrigger, InboxClaim, InboxTarget};
    let runtime = runtime();
    let binding = runtime.store.ensure_local_machine_binding().unwrap();
    let agent = runtime.store.create_agent_row(&CreateAgentRow {
        name:"Peer no directory".into(),tag:"pdir".into(),role:AgentRole::Assistant,
        project_id:None,workspace_id:None,persona_ref:None,
        residence:AgentResidence {machine_id:binding.machine_id,harness:ResidenceHarness::OpenCode,
            address_json:r#"{"server":"server","session":"ses_pdir","version":1}"#.into(),epoch:0,state:ResidenceState::Live},
        created_at_ms:1,
    }).unwrap();
    let body=json!({"kind":"peer_message","from_agent":"Sender","from_session_id":"sender","from_harness":"opencode","content":"a peer message"});
    runtime.store.queue_agent_delivery(&agent.agent_id,Some("pm_pdir"),&"a".repeat(64),body.to_string().as_bytes(),"high",None,None,None,false).unwrap();
    runtime.store.bus_produce_peer(&agent.agent_id,"pm_pdir").unwrap();
    let target=InboxTarget::Head(agent.agent_id.clone());
    let item=runtime.store.inbox_pending_items(&target).unwrap().pop().unwrap();

    assert!(runtime.store.list_pending_wake_fires(&agent.agent_id).unwrap().is_empty());
    assert_eq!(runtime.store.inbox_pending_items(&target).unwrap().len(),1);
    rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap().execute_batch("ALTER TABLE peer_messages RENAME TO peer_messages_hidden").unwrap();
    let result=runtime.store.inbox_claim(&InboxClaim {target,candidate_ids:vec![item.item_id.clone()],
        trigger:ClaimTrigger::Wake,expected_residence_epoch:0,observation:ActivityObservation {
            boot_id:"boot".into(),sequence:1,idle:true,capabilities:json!({})},ride_only_ids:vec![],now_ms:item.created_at_ms+2});
    assert!(result.is_err(),"a source read failure cannot be treated as permission to send");
    assert_eq!(runtime.store.inbox_get(&item.item_id).unwrap().unwrap().state,cortexkit_role_agent_inbox::read::ItemState::Pending);
}
    };
}
    pub(crate) use wake_external_events_manager_tests_items;
}

use crate::campaign::SLOW_SWEEP_MS;
use prefrontal_campaign::campaign::scaffolding::diagnostics_enabled;
#[cfg(test)]
use prefrontal_campaign::campaign::scaffolding::sha256_bytes;
use prefrontal_campaign::consult::query_items::parse_page_params;
use prefrontal_campaign::consult::runtime::load_consult_retention_days;
#[cfg(test)]
use prefrontal_campaign::consult::runtime::{
    consult_attempt_id, default_task_output_directory, synthesis_sentinels,
};
use prefrontal_campaign::spec::runtime::{
    render_spec_supersession_correction, spec_resume_reminder_source,
    SPEC_SUPERSESSION_CORRECTION_KEY,
};

#[cfg(test)]
pub(crate) use crate::llm_runner_consumer::service_items::route_metadata_json;

use crate::llm_runner_consumer::service_items::mint_uuid_like;

use prefrontal_core::held_memory::HeldBytes;
use std::borrow::Borrow;
#[cfg(any(test, feature = "test-support"))]
use std::collections::BTreeMap;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicI64};
#[cfg(any(test, feature = "test-support"))]
use std::sync::atomic::{AtomicU64, AtomicUsize};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use prefrontal_core::ask::store::AskStore;
use prefrontal_core::ask::types::{AskPurpose, AskRequest};
use prefrontal_core::effects::dispatch::DispatchOutcome;
use prefrontal_core::effects::store::{EffectStore, OrphanAbortGuard, RecordOutcome};
use prefrontal_core::effects::types::{EffectIntent, EffectStatus};
use prefrontal_core::manager::candidacy::SessionCandidacy;
use prefrontal_core::manager::store::{
    ManagerTaskStore, TaskCasOutcome, TaskStateUpdate, WorktreeCasOutcome,
};
use prefrontal_core::manager::task_record::{
    FinalizationIntentSpec, ManagerTaskRecord, TaskResultRecord,
};
use prefrontal_core::manager::{is_substrate_owner, WorkerSubstrate};
use prefrontal_core::work_graph::store::WorkGraphStore;
use prefrontal_core::work_graph::types::WorkItemStatus;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use serde_json::{json, Value};
use tokio::sync::Mutex as AsyncMutex;

use crate::clock::now_ms;
use crate::llm_runner_consumer::{LlmRunnerRunState, BROCA_MASON_WORKLOAD};
use crate::op_error::ManagerOpError;
use crate::project_worker_slots::{ProjectSlot, ProjectWorkerSlots};
use crate::routing_cooldown::CompletionKind;
use crate::routing_wire::RouteOutcome;
use crate::task_lifecycle::worker_plan_admission::{worker_preflight_scope, MasonPlanUnavailable};
use crate::work_run_state::{
    parse_llm_runner_run_state, route_decision_id_for_task, runs_on_llm_runner,
};
use crate::worktree::task_checkout::parse_worktree;

use crate::llm_runner_consumer::service_items::routing_select_input;
use crate::llm_runner_consumer::service_items::selected_model_json;
use crate::llm_runner_consumer::service_items::string_array;
use crate::system_reminder::require_system_reminder;
use crate::task_lifecycle::work_delivery_items::build_provider_consent_notice_text;
use crate::task_lifecycle::work_delivery_items::build_worker_prompt_payload;
use crate::task_lifecycle::work_delivery_items::load_launch_window;
use crate::task_lifecycle::work_delivery_items::parse_work_quality_param;
use crate::task_lifecycle::work_delivery_items::prompt_err;
use crate::task_lifecycle::work_delivery_items::slot_prompt;
use crate::task_lifecycle::work_delivery_items::slot_prompt_eligible;
use crate::task_lifecycle::work_delivery_items::BindOutcome;
#[cfg(any(test, feature = "test-support"))]
use crate::task_lifecycle::work_delivery_items::HostStatusProbe;
use crate::task_lifecycle::work_delivery_items::QueuedTask;
use crate::task_lifecycle::work_delivery_items::SlotPrompt;
use crate::task_lifecycle::work_delivery_items::StartGuard;
use crate::task_lifecycle::work_delivery_items::FIRST_SENDS_PER_WINDOW;
use crate::task_lifecycle::work_delivery_items::FIRST_SEND_WINDOW_MS;
use crate::task_lifecycle::work_delivery_items::INITIAL_LAUNCH_WINDOW_KEY;
use crate::task_lifecycle::work_delivery_items::PROVIDER_CONSENT_NOTICE_ANSWER_GRACE_MS;
use crate::task_lifecycle::work_delivery_items::PROVIDER_CONSENT_NOTICE_MAX_AGE_MS;
use crate::task_lifecycle::work_delivery_items::STARTUP_STEERS_KEY;
use crate::task_lifecycle::work_launch_items::is_revival_account_refusal;
use crate::task_lifecycle::work_launch_items::linked_revival_prompt_receipt;
use crate::task_lifecycle::work_launch_items::prompt_intent_receipt;
use crate::task_lifecycle::work_launch_items::session_activity_since;
use crate::task_lifecycle::work_launch_items::RunPromptLanding;
use crate::task_lifecycle::work_launch_items::ASK_DELIVERY_PASS_LIMIT;
use crate::task_lifecycle::work_launch_items::FINALIZE_DISPATCH_GRACE_MS;
use crate::task_lifecycle::work_launch_items::FINALIZE_RECONCILE_DEADLINE_MS;
use crate::task_lifecycle::work_launch_items::MAX_CONCURRENT_DELETE_CASCADES;
use crate::task_lifecycle::work_launch_items::MAX_CONCURRENT_GATE_EVALS;
use crate::task_lifecycle::work_launch_items::MAX_CONCURRENT_STATUS_POLLS;
use crate::task_lifecycle::work_launch_items::MAX_POLLS_PER_RUNNER;
use crate::task_lifecycle::work_params::opt_str;
use crate::task_lifecycle::work_params::req_str;
use crate::task_lifecycle::work_prompt_items::adopted_launch_reply;
use crate::task_lifecycle::work_prompt_items::deterministic_create_token;
use crate::task_lifecycle::work_prompt_items::execution_never_started;
use crate::task_lifecycle::work_prompt_items::is_terminal_state_token;
use crate::task_lifecycle::work_prompt_items::model_key_from_json;
use crate::task_lifecycle::work_prompt_items::InitialPromptOutcome;
use crate::task_lifecycle::work_prompt_items::StandaloneRetryPolicy;
use crate::task_lifecycle::work_prompt_items::SupersedeClaim;
use crate::task_lifecycle::work_prompt_items::EXECUTION_LIVE;
use crate::task_lifecycle::work_prompt_items::RETRY_BASE_WITH_COMMITS;
use crate::task_lifecycle::work_recovery_items::model_refusal_route;
use crate::task_lifecycle::work_recovery_items::SessionErrorAutoResumeState;
use crate::task_lifecycle::work_session_items::task_model_provider;
use crate::task_lifecycle::work_session_items::write_progress_key;
#[cfg(any(test, feature = "test-support"))]
use crate::task_lifecycle::work_test_support::BrocaWorkerTest;
use crate::task_lifecycle::working_set::NonTerminalTaskWorkingSet;
use crate::worker_run_limits::INITIAL_PROMPT_RECONCILE_DEADLINE_MS;

/// Owns work launch coordination and execution state.
#[derive(Clone)]
pub struct WorkService {
    pub ctx: Arc<crate::core_context::CoreContext>,
    routing_preferences: Arc<tokio::sync::watch::Sender<i64>>,
    pub(crate) persona: Arc<crate::persona_service::PersonaService>,
    pub(crate) catalog_policy:
        Arc<std::sync::OnceLock<Arc<crate::llm_runner_consumer::catalog_policy::CatalogPolicy>>>,
    pub(crate) catalog_driver: Arc<super::worker_catalog_drive::CatalogDriver>,
    pub(crate) runner_cleanup_startup: Arc<tokio::sync::OnceCell<()>>,
    /// Stable epoch mirror for the singleton `Broca` effect provider. Re-creating this per
    /// dispatch can make the first successful reply look like a reconnect and sweep its own intent
    /// to `outcome_unknown` before the success CAS settles.
    pub llm_runner_mirror: Arc<Mutex<prefrontal_core::effects::dispatch::EpochMirror>>,
    pub worker_reads: Arc<crate::task_lifecycle::worker_read::WorkerReads>,
    pub fleet_refetch_catalogs: Arc<crate::runner_head_refresh::tool_refetch::FleetCatalogs>,
    pub(super) runner_control_overlays: Arc<super::runner_control_overlays::RunnerControlOverlays>,
    pub unshipped_settled_work: Arc<crate::diagnostics_unshipped::State>,
    pub owned_stall_monitor: Arc<crate::worker_liveness::owned_stall::OwnedStallMonitor>,
    /// Tracks when each worker session should be checked for completion, from launch
    /// until termination. Hold the mutex only for brief reads or updates, never across an await.
    pub candidacy: Arc<Mutex<HashMap<String, SessionCandidacy>>>,
    /// Runner waits that need fresh status reads, but no clock or notice after restart.
    pub(crate) transient_substrate_waits: Arc<Mutex<HashMap<String, TransientSubstrateWait>>>,
    /// Test-only worker transcripts for the completion sweep and startup recovery.
    #[cfg(any(test, feature = "test-support"))]
    pub unconditional_completion_sweep_transcripts:
        Arc<Mutex<HashMap<String, Vec<prefrontal_core::manager::canonical::CanonicalMessage>>>>,
    /// Test-only scripted dispatch outcome for request-path effect coverage without a host.
    #[cfg(any(test, feature = "test-support"))]
    pub dispatch_outcome_override: Arc<Mutex<Option<DispatchOutcome>>>,
    #[cfg(any(test, feature = "test-support"))]
    pub pause_safe_stop_probe: Arc<Mutex<Option<Arc<crate::worker_pause::SafeStopProbe>>>>,
    #[cfg(any(test, feature = "test-support"))]
    pub pause_ingress_probe: Arc<crate::worker_pause::PauseIngressProbe>,
    /// Test-only override for scripted model-runner replies.
    #[cfg(any(test, feature = "test-support"))]
    pub llm_runner_consumer_override:
        Arc<Mutex<Option<Arc<crate::llm_runner_consumer::LlmRunnerConsumer>>>>,
    #[cfg(any(test, feature = "test-support"))]
    pub llm_runner_substrate_overrides: Arc<
        Mutex<
            BTreeMap<
                String,
                (
                    usize,
                    Result<Arc<crate::llm_runner_consumer::LlmRunnerConsumer>, String>,
                ),
            >,
        >,
    >,
    /// task_ids currently being driven by the completing-recovery pass: an EFFICIENCY guard
    /// so two recovery passes don't redundantly re-finalize the same row. Correctness does NOT
    /// depend on it (finalize is idempotent: snapshot is write-once, the terminal CAS has one
    /// winner, intent inserts re-arm a retired row but never duplicate: ON CONFLICT DO UPDATE).
    pub completing_recovery_in_flight: Arc<Mutex<std::collections::HashSet<String>>>,
    /// Per-task guard for an IN-FLIGHT background_prompt (steer/resume/follow-up). SEPARATE from
    /// starts_in_flight (which guards the create/start-recovery window): a concurrent second prompt
    /// of the same task is rejected `prompt_in_flight` rather than racing a second slot acquire or a
    /// double prompt dispatch. RAII-cleared on every manager.prompt exit.
    pub prompts_in_flight: Arc<Mutex<std::collections::HashSet<String>>>,
    /// Max subagent spawn depth. The launch path derives the parent lineage from the durable
    /// manager-task ledger, then reads this policy value before creating any task or host effect.
    /// Defaults to three generations; the user may change it in worker settings.
    pub max_depth: Arc<std::sync::atomic::AtomicI64>,
    /// Mason quiet-worktree window before `no_edits_since_launch`. Default twenty minutes.
    pub no_edits_since_launch_after_ms: Arc<AtomicI64>,
    /// Lets the limits on waiting leave out the time that the computer slept.
    pub awake: Arc<crate::awake_time::AwakeTime>,
    /// The stall watchdog's pass clock, probe and per-task caches (see `worker_liveness::stall_watchdog`).
    pub stall_watchdog: Arc<crate::worker_liveness::StallWatchdogRuntime>,
    /// Last cadence registration of the event-independent completion sweep. The pass itself reads
    /// only durable rows and worker transcripts; this process-local value merely throttles it.
    pub last_unconditional_completion_sweep_at: Arc<AtomicI64>,
    /// Prevent a slow ten-row transcript pass from overlapping its next three-minute registration.
    /// Correctness remains in the durable completion CAS; this flag only preserves the I/O bound.
    pub unconditional_completion_sweep_in_flight: Arc<AtomicBool>,
    pub(crate) unconditional_completion_sweep_cursor: Arc<Mutex<Option<(i64, String)>>>,
    pub(crate) completion_retries: Arc<crate::worker_liveness::completion_retry::CompletionRetries>,
    /// Revived tasks whose session was seen working since the run began, with that run's
    /// start. Their prompt arrived, so the delivery check needn't look at them again.
    pub(crate) revival_prompts_landed: Arc<Mutex<HashMap<String, i64>>>,
    /// Keeps one pass over unconfirmed Mason first sends running at a time; a slow Broca
    /// must not stack a probe per recovery cadence. Process-local throttle only.
    pub first_send_probe_in_flight: Arc<AtomicBool>,
    /// Counts list_completed_work_missing_delivery invocations so tests can prove a complete()
    /// pass is not relaunched on the next 30-second tick.
    #[cfg(any(test, feature = "test-support"))]
    pub delivery_backfill_list_calls: Arc<AtomicUsize>,
    /// Broca runs whose context-overflow revival is being handled in this process, keyed by
    /// task id and run id. The session error event and the status poll both report the same
    /// overflow; the second report must leave the revival to the first rather than race it
    /// for the worktree and fail the task. In-memory: after a restart the durable revival
    /// record and the replaced session id are what stop a repeat.
    pub context_overflow_revivals_in_flight: Arc<Mutex<HashSet<String>>>,
    pub show_reads: crate::task_lifecycle::show_read::ShowReads,
    /// Per-task serialization for Broca run-state read/modify/write updates.
    pub llm_runner_task_locks: Arc<AsyncMutex<HashMap<String, std::sync::Weak<AsyncMutex<()>>>>>,
    /// Boot-hydrated projection of non-terminal tasks used by the infrequent status sweep during
    /// recovery. SQLite remains authoritative, and this projection is reconciled once per cycle.
    pub working_set: Arc<NonTerminalTaskWorkingSet>,
    #[cfg(any(test, feature = "test-support"))]
    pub prompt_dispatches: Arc<Mutex<Vec<String>>>,
    /// Test-only order log for effects sent through the scripted dispatch seam.
    #[cfg(any(test, feature = "test-support"))]
    pub scripted_dispatch_effect_order: Arc<Mutex<Vec<String>>>,
    /// Test-only provider-boundary answers for optional worker plans and first sends.
    #[cfg(any(test, feature = "test-support"))]
    pub broca_worker_test: Arc<Mutex<Option<BrocaWorkerTest>>>,
    /// Test-only catalog transport; worker scope admission and launch recording stay real.
    #[cfg(any(test, feature = "test-support"))]
    pub broca_worker_catalog:
        Arc<Mutex<Option<Arc<crate::fetch_plan::production::SubcPreflightPort>>>>,
    /// Test-only host status for prompt revival paths that need no live provider.
    #[cfg(any(test, feature = "test-support"))]
    pub prompt_status_override: Arc<Mutex<Option<HostStatusProbe>>>,
    /// Test-only scripted Broca `run.status` reply for substrate status polls without an engine.
    #[cfg(any(test, feature = "test-support"))]
    pub llm_runner_status_override:
        Arc<Mutex<Option<crate::llm_runner_consumer::LlmRunnerStatusSnapshot>>>,
    #[cfg(any(test, feature = "test-support"))]
    pub llm_runner_work_show_status_reads: Arc<AtomicU64>,
    #[cfg(any(test, feature = "test-support"))]
    pub llm_runner_work_show_status_delay_ms: Arc<AtomicU64>,
    /// Test-only delay that keeps an eager prompt attempt in flight past a tiny reply budget.
    #[cfg(any(test, feature = "test-support"))]
    pub prompt_eager_dispatch_delay_ms: Arc<AtomicU64>,
    /// Test-only delay, in milliseconds, before a launch plans its worktree; zero adds none.
    /// A fixture repository plans in about a millisecond, which can beat even an expired
    /// planning timeout; a delay makes "planning got no budget" observable.
    #[cfg(any(test, feature = "test-support"))]
    pub worktree_plan_delay_ms: Arc<AtomicU64>,
    /// Bounds runtime tests without spending the production wait on a held checkout.
    #[cfg(any(test, feature = "test-support"))]
    pub retry_checkout_wait_ms: Arc<AtomicU64>,
    #[cfg(any(test, feature = "test-support"))]
    pub retry_checkout_waiting: Arc<tokio::sync::Notify>,
    /// Test-only interleave after a known prompt refusal and before its current-run terminal CAS.
    #[cfg(any(test, feature = "test-support"))]
    pub prompt_terminal_settle_hook: Arc<Mutex<Option<Box<dyn FnOnce() + Send>>>>,
    #[cfg(any(test, feature = "test-support"))]
    pub completion_claim_hook: Arc<Mutex<Option<Box<dyn FnOnce() + Send>>>>,
    /// Counts scripted dispatch_one calls so a second liveness pass can prove it did not re-nudge.
    #[cfg(any(test, feature = "test-support"))]
    pub scripted_dispatch_calls: Arc<AtomicUsize>,
    /// Caps concurrent gate evals so an idle flood cannot exhaust the host
    /// connection / store. Sized BELOW the host's concurrent-read capacity, reserving
    /// headroom for the slow sweep's own reads.
    pub gate_semaphore: Arc<tokio::sync::Semaphore>,
    /// caps concurrent status-POLLS in the slow sweep, so the sweep polls sessions in
    /// bounded-parallel (a slow provider stalls only its own poll, not the whole sweep)
    /// without unleashing one host call per session at once. Separate budget from the gate
    /// semaphore (polls are cheaper than gate evals).
    pub status_poll_semaphore: Arc<tokio::sync::Semaphore>,
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) startup_steer_progress_reads: Arc<AtomicUsize>,
    /// PER-RUNNER sub-cap on concurrent status polls, acquired BEFORE the global
    /// status_poll_semaphore. Without it, one DOWN runner's polls (each parked up to CALL_TIMEOUT)
    /// could consume ALL global permits and starve status updates to HEALTHY runners (head-of-line
    /// blocking). Capping each runner to MAX_POLLS_PER_RUNNER means a down runner holds at most
    /// that many global permits, leaving the rest for healthy ones. Runners are few + long-lived,
    /// so the map needs no cleanup.
    runner_poll_semaphores: Arc<std::sync::Mutex<HashMap<String, Arc<tokio::sync::Semaphore>>>>,
    /// caps concurrent session.deleted cascades. ingest_event offloads each cascade to a spawned
    /// task (so the event sink returns immediately); without a bound a delete STORM (a parent with
    /// many children, or a bulk teardown) could spawn arbitrarily many cascades all contending on
    /// the single store Mutex. A small permit budget bounds that contention while still letting the
    /// common single-delete case run immediately.
    pub cascade_semaphore: Arc<tokio::sync::Semaphore>,
    /// Monotonic cursor that rotates the candidacy-tick scan start each tick, so a saturated gate
    /// semaphore does not perpetually starve the tail of the (fixed-order) candidate set.
    pub candidacy_tick_cursor: Arc<std::sync::atomic::AtomicU64>,
    /// Per-model concurrency slots. A launch try-acquires before create_session; a
    /// task at the limit is left QUEUED (Pending) and a promote pass starts it when a slot
    /// frees. The completion path releases BEFORE the parent notify.
    pub project_slots: Arc<ProjectWorkerSlots>,
    pub slot_guards: Arc<Mutex<HashMap<String, ProjectSlot>>>,
    pub queued: Arc<Mutex<HashMap<String, QueuedTask>>>,
    pub queue_clock: Arc<Mutex<i64>>,
    pub initial_launch_sends: Arc<Mutex<HashMap<String, Vec<i64>>>>,
    /// Launches that `initial_launch_sends` made wait.
    pub(super) launches_held_back: super::work_delivery_items::LaunchesHeldBack,
    pub(super) first_send_plans: super::first_send_plan::FirstSendPlans,
    pub queue_promotion: Arc<tokio::sync::Mutex<()>>,
    pub(super) launch_asks: Arc<super::held_launch::LaunchAsks>,
    /// The census of non-terminal tasks a drains pass shares among its steps.
    pub task_census: Arc<crate::worker_liveness::drains_pass::TaskCensus>,
    /// Queued refused sends the promote pass found not due, by task id (see
    /// `RefusedSendWait`).
    pub(crate) refused_send_waits:
        Arc<Mutex<HashMap<String, crate::task_lifecycle::work_service_queue::RefusedSendWait>>>,
    /// Time a launch most recently won a slot, excluding time spent in the FIFO queue.
    pub launch_started_at: Arc<Mutex<HashMap<String, i64>>>,
    /// task_ids whose start has been committed (slot acquired) but has not exited yet. Recovery
    /// SKIPS these: before the spawned future polls, the durable row can still be `pending`, and
    /// after Pending→Starting a create intent may not exist yet. Requeuing either window would
    /// double-spawn. RAII-cleared on every start_task exit.
    pub starts_in_flight: Arc<Mutex<std::collections::HashSet<String>>>,
    /// Per-session record of failing Broca reads (refusal code, class, verdict and when the
    /// failures began), kept while the session's unreadable clocks run. It lets core log the
    /// refusal once per code and tell a permanent Broca refusal on a live worker apart from
    /// an unreadable provider. Process-local; cleared when reads succeed again.
    pub broca_read_failures:
        Arc<Mutex<HashMap<String, crate::llm_runner_consumer::BrocaReadFailure>>>,
    pub retry_launches: Arc<Mutex<crate::task_lifecycle::retry_queue::Queue>>,
    #[cfg(any(test, feature = "test-support"))]
    pub retry_preservation_control:
        Arc<Mutex<Option<Arc<crate::worktree::RetryPreservationControl>>>>,
}

impl WorkService {
    pub fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.collection("work.candidacy", &self.candidacy);
        report.collection("work.substrate_waits", &self.transient_substrate_waits);
        report.collection("work.queued_launches", &self.queued);
        report.collection("work.first_sends", &self.initial_launch_sends);
        report.collection("work.launch_starts", &self.launch_started_at);
        report.collection("work.landed_prompts", &self.revival_prompts_landed);
        report.collection("work.task_locks", &self.llm_runner_task_locks);
        report.collection("work.retry_launches", &self.retry_launches);
        report.measured("work.launch_slots", &self.slot_guards, |slots, meter| {
            let each = std::mem::size_of::<(String, ProjectSlot)>();
            let names: usize = slots.keys().map(|task| task.held_bytes(meter)).sum();
            (slots.len(), names + slots.len() * each)
        });
        self.worker_reads.held_memory(report);
        self.fleet_refetch_catalogs.held_memory(report);
        self.runner_control_overlays.held_memory(report);
        self.unshipped_settled_work.held_memory(report);
        self.stall_watchdog.held_memory(report);
        self.completion_retries.held_memory(report);
        self.working_set.held_memory(report);
        self.first_send_plans.held_memory(report);
        report.collection("work.task_census", &self.task_census);
    }
}

pub(crate) struct TransientSubstrateWait {
    pub(crate) run_id: Option<String>,
    pub(crate) since: i64,
}
prefrontal_core::held_bytes!(TransientSubstrateWait { run_id });

impl WorkService {
    pub fn new(
        ctx: Arc<crate::core_context::CoreContext>,
        persona: Arc<crate::persona_service::PersonaService>,
    ) -> Self {
        let store = &ctx.store;
        Self {
            persona,
            catalog_policy: Arc::default(),
            catalog_driver: Arc::default(),
            runner_cleanup_startup: Arc::default(),
            llm_runner_mirror: Arc::new(Mutex::new(
                prefrontal_core::effects::dispatch::EpochMirror::new(),
            )),
            worker_reads: Arc::new(crate::task_lifecycle::worker_read::WorkerReads::default()),
            fleet_refetch_catalogs: Arc::default(),
            runner_control_overlays: Arc::default(),
            unshipped_settled_work: Arc::default(),
            owned_stall_monitor: Arc::default(),
            candidacy: Arc::new(Mutex::new(HashMap::new())),
            transient_substrate_waits: Arc::default(),
            #[cfg(any(test, feature = "test-support"))]
            unconditional_completion_sweep_transcripts: Arc::new(Mutex::new(HashMap::new())),
            #[cfg(any(test, feature = "test-support"))]
            dispatch_outcome_override: Arc::new(Mutex::new(None)),
            #[cfg(any(test, feature = "test-support"))]
            pause_safe_stop_probe: Arc::new(Mutex::new(None)),
            #[cfg(any(test, feature = "test-support"))]
            pause_ingress_probe: Arc::new(crate::worker_pause::PauseIngressProbe::default()),
            #[cfg(any(test, feature = "test-support"))]
            llm_runner_consumer_override: Arc::new(Mutex::new(None)),
            #[cfg(any(test, feature = "test-support"))]
            llm_runner_substrate_overrides: Arc::default(),
            completing_recovery_in_flight: Arc::new(Mutex::new(std::collections::HashSet::new())),
            prompts_in_flight: Arc::new(Mutex::new(std::collections::HashSet::new())),
            max_depth: Arc::new(std::sync::atomic::AtomicI64::new(
                crate::policy::DEFAULT_WORKER_NESTING,
            )),
            no_edits_since_launch_after_ms: Arc::new(AtomicI64::new(
                crate::task_lifecycle::worker_visibility::NO_EDITS_SINCE_LAUNCH_AFTER_MS,
            )),
            awake: Arc::new(crate::awake_time::AwakeTime::load(store)),
            stall_watchdog: Arc::new(crate::worker_liveness::StallWatchdogRuntime::default()),
            last_unconditional_completion_sweep_at: Arc::new(AtomicI64::new(0)),
            unconditional_completion_sweep_in_flight: Arc::new(AtomicBool::new(false)),
            unconditional_completion_sweep_cursor: Arc::default(),
            completion_retries: Arc::default(),
            revival_prompts_landed: Arc::default(),
            first_send_probe_in_flight: Arc::new(AtomicBool::new(false)),
            #[cfg(any(test, feature = "test-support"))]
            delivery_backfill_list_calls: Arc::new(AtomicUsize::new(0)),
            context_overflow_revivals_in_flight: Arc::new(Mutex::new(HashSet::new())),
            show_reads: Default::default(),
            llm_runner_task_locks: Arc::new(AsyncMutex::new(HashMap::new())),
            working_set: Arc::new(NonTerminalTaskWorkingSet::default()),
            #[cfg(any(test, feature = "test-support"))]
            prompt_dispatches: Arc::new(Mutex::new(Vec::new())),
            #[cfg(any(test, feature = "test-support"))]
            scripted_dispatch_effect_order: Arc::new(Mutex::new(Vec::new())),
            #[cfg(any(test, feature = "test-support"))]
            broca_worker_test: Arc::new(Mutex::new(None)),
            #[cfg(any(test, feature = "test-support"))]
            broca_worker_catalog: Arc::new(Mutex::new(None)),
            #[cfg(any(test, feature = "test-support"))]
            prompt_status_override: Arc::new(Mutex::new(None)),
            #[cfg(any(test, feature = "test-support"))]
            llm_runner_status_override: Arc::new(Mutex::new(None)),
            #[cfg(any(test, feature = "test-support"))]
            llm_runner_work_show_status_reads: Arc::new(AtomicU64::new(0)),
            #[cfg(any(test, feature = "test-support"))]
            llm_runner_work_show_status_delay_ms: Arc::new(AtomicU64::new(0)),
            #[cfg(any(test, feature = "test-support"))]
            prompt_eager_dispatch_delay_ms: Arc::new(AtomicU64::new(0)),
            #[cfg(any(test, feature = "test-support"))]
            worktree_plan_delay_ms: Arc::new(AtomicU64::new(0)),
            #[cfg(any(test, feature = "test-support"))]
            retry_checkout_wait_ms: Arc::new(AtomicU64::new(20_000)),
            #[cfg(any(test, feature = "test-support"))]
            retry_checkout_waiting: Arc::new(tokio::sync::Notify::new()),
            #[cfg(any(test, feature = "test-support"))]
            prompt_terminal_settle_hook: Arc::new(Mutex::new(None)),
            #[cfg(any(test, feature = "test-support"))]
            completion_claim_hook: Arc::new(Mutex::new(None)),
            #[cfg(any(test, feature = "test-support"))]
            scripted_dispatch_calls: Arc::new(AtomicUsize::new(0)),
            gate_semaphore: Arc::new(tokio::sync::Semaphore::new(MAX_CONCURRENT_GATE_EVALS)),
            status_poll_semaphore: Arc::new(tokio::sync::Semaphore::new(
                MAX_CONCURRENT_STATUS_POLLS,
            )),
            #[cfg(any(test, feature = "test-support"))]
            startup_steer_progress_reads: Arc::new(AtomicUsize::new(0)),
            runner_poll_semaphores: Arc::new(std::sync::Mutex::new(HashMap::new())),
            cascade_semaphore: Arc::new(tokio::sync::Semaphore::new(
                MAX_CONCURRENT_DELETE_CASCADES,
            )),
            candidacy_tick_cursor: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            project_slots: Arc::default(),
            slot_guards: Arc::new(Mutex::new(HashMap::new())),
            queued: Arc::new(Mutex::new(HashMap::new())),
            queue_clock: Arc::new(Mutex::new(0)),
            initial_launch_sends: Arc::new(Mutex::new(load_launch_window(
                store,
                INITIAL_LAUNCH_WINDOW_KEY,
            ))),
            launches_held_back: Default::default(),
            first_send_plans: Default::default(),
            queue_promotion: Arc::new(tokio::sync::Mutex::new(())),
            launch_asks: Arc::default(),
            routing_preferences: Arc::new(tokio::sync::watch::channel(i64::MIN).0),
            task_census: Arc::default(),
            refused_send_waits: Arc::default(),
            launch_started_at: Arc::new(Mutex::new(HashMap::new())),
            starts_in_flight: Arc::new(Mutex::new(std::collections::HashSet::new())),
            broca_read_failures: Arc::new(Mutex::new(HashMap::new())),
            retry_launches: Arc::new(Mutex::new(
                crate::task_lifecycle::retry_queue::Queue::default(),
            )),
            #[cfg(any(test, feature = "test-support"))]
            retry_preservation_control: Arc::new(Mutex::new(None)),
            ctx,
        }
    }

    #[cfg(feature = "test-support")]
    pub fn reserve_prompt_slot_for_test(&self, task_id: &str) -> bool {
        self.ctx
            .store
            .get_task(task_id)
            .unwrap()
            .is_some_and(|task| self.reserve_project_for_revival(&task))
    }

    pub fn root_worker_limit(&self, root: &str) -> Result<Option<u32>, ManagerOpError> {
        let config = self
            .ctx
            .core_config
            .latest(Some(Path::new(root)))
            .map_err(|refusal| ManagerOpError::invalid(refusal.message()))?;
        Ok(applied_worker_limit(&config))
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn root_worker_compaction(&self, root: &str) -> Result<bool, ManagerOpError> {
        crate::llm_runner_consumer::worker_plan_refresh::worker_compaction(
            &self.ctx.core_config,
            root,
        )
    }

    pub fn project_worker_limit(
        &self,
        project: &str,
        root: &str,
    ) -> Result<Option<u32>, ManagerOpError> {
        let settings = &self.ctx.core_config;
        if settings.projects_enabled() {
            let view = settings
                .effective_for_project(Path::new(root), project)
                .map_err(|refusal| ManagerOpError::invalid(refusal.message()))?;
            return Ok(applied_worker_limit(&view));
        }
        // Without project delivery, preserve the cap calculation over the local views.
        let mut roots = BTreeSet::from([root.to_string()]);
        if let Some(snapshot) = self
            .ctx
            .store
            .agent_placement_snapshot()
            .map_err(ManagerOpError::store)?
        {
            for placement in snapshot
                .projects
                .into_iter()
                .filter(|placement| placement.project_id == project)
            {
                roots.extend(placement.roots);
            }
        }
        let limits = roots
            .iter()
            .map(|root| self.root_worker_limit(root))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(limits.into_iter().flatten().min())
    }

    pub(crate) async fn ensure_queued_project_settings(
        &self,
        queued: &QueuedTask,
    ) -> Result<(), ManagerOpError> {
        if let (Some(project), Some(root)) =
            (queued.project.as_deref(), queued.project_root.as_deref())
        {
            self.ctx
                .core_config
                .ensure_project(Path::new(root), project)
                .await
                .map_err(|refusal| ManagerOpError::invalid(refusal.message()))?;
        }
        Ok(())
    }

    pub(super) fn next_queue_arrival(&self, now: i64) -> i64 {
        let mut clock = self.queue_clock.lock().expect("queue clock poisoned");
        *clock = now.max(clock.saturating_add(1));
        *clock
    }

    /// A capped project's ready workers enter in durable arrival order. A
    /// launch that waits for a model account doesn't count until its next try,
    /// nor does a resume after a failed one. A refused message never counts,
    /// because it needs no place of its own. Neither does a launch while its
    /// campaign is paused.
    pub fn try_task_slot(
        &self,
        task_id: &str,
        queued: &QueuedTask,
    ) -> Result<Option<ProjectSlot>, ()> {
        let Some(project) = queued.project.as_deref() else {
            return Ok(None);
        };
        let root = queued.project_root.as_deref().ok_or(())?;
        let limit = self.project_worker_limit(project, root).map_err(|_| ())?;
        // Look at the count first: the earlier tasks may need a read of the store.
        if limit.is_some_and(|limit| {
            self.project_slots.project_running(project) >= limit
                || !self.earlier_ready(task_id, queued).is_empty()
        }) {
            return Err(());
        }
        self.project_slots
            .reserve(project, limit)
            .map(Some)
            .ok_or(())
    }

    /// The project's queued tasks that take a place before this one.
    pub(super) fn earlier_ready(&self, task_id: &str, queued: &QueuedTask) -> Vec<String> {
        self.earlier_in_queue(task_id, queued, |older| {
            !older.refused_send
                && older.account_retry_at.is_none_or(|at| now_ms() >= at)
                && self.owner_resume_due(older)
        })
    }

    /// The project's queued tasks that arrived before this one and that `counts` accepts. A
    /// launch that its paused campaign holds back is left out: it keeps its time in the queue,
    /// but it can't start, and the campaign may need the place to resume.
    fn earlier_in_queue(
        &self,
        task_id: &str,
        queued: &QueuedTask,
        counts: impl Fn(&QueuedTask) -> bool,
    ) -> Vec<String> {
        let mut earlier = Vec::new();
        let mut launches = Vec::new();
        for (id, older) in self.queued.lock().expect("queued poisoned").iter() {
            if id == task_id
                || older.project != queued.project
                || (older.queued_at, id.as_str()) >= (queued.queued_at, task_id)
                || !counts(older)
            {
                continue;
            }
            earlier.push(id.clone());
            // A campaign's pause ends only after its stopped workers have resumed, so a resume
            // doesn't wait for that end.
            if !older.prompt && !older.resume && !older.auth_resend {
                launches.push(id.clone());
            }
        }
        if !launches.is_empty() {
            // If the pauses can't be read, everybody keeps their turn.
            if let Ok(held) = self.ctx.store.launches_held_by_campaign(&launches) {
                earlier.retain(|id| !held.contains(id));
            }
        }
        earlier
    }

    /// Whether a place is left for this task once the earlier ones have theirs. Takes none.
    pub(super) fn place_in_reach(&self, task_id: &str, queued: &QueuedTask) -> bool {
        let Some(project) = queued.project.as_deref() else {
            return true;
        };
        let Some(root) = queued.project_root.as_deref() else {
            return false;
        };
        match self.project_worker_limit(project, root) {
            Ok(None) => true,
            Ok(Some(limit)) => {
                let taken = self.project_slots.project_running(project);
                taken < limit
                    && taken as usize + self.earlier_ready(task_id, queued).len() < limit as usize
            }
            Err(_) => false,
        }
    }

    pub fn project_cap_wait(&self, task: &ManagerTaskRecord) -> Option<String> {
        if task.task_state.as_deref() != Some("pending") {
            return None;
        }
        let queued = QueuedTask::from_record(task, 0);
        let project = queued.project.as_deref()?;
        let limit = self
            .project_worker_limit(project, queued.project_root.as_deref()?)
            .ok()??;
        let running = self.project_slots.project_running(project);
        (running >= limit)
            .then(|| format!("queued: project cap {limit} reached ({running} running)"))
    }

    pub fn queued_launch_status(&self, task: &ManagerTaskRecord) -> Option<Value> {
        if task.task_state.as_deref() != Some("pending")
            || task.started_at.is_some()
            || task.session_id.is_some()
        {
            return None;
        }
        let task_id = task.background_task_id.as_str();
        let queued = self
            .queued
            .lock()
            .expect("queued poisoned")
            .get(task_id)
            .cloned();
        let held = crate::routing_wait::launch_routing_wait(task);
        if queued.as_ref().is_some_and(|row| row.prompt) || (queued.is_none() && held.is_none()) {
            return None;
        }
        let since = held
            .as_ref()
            .map(|wait| wait.since_ms)
            .or_else(|| queued.as_ref().map(|row| row.queued_at))?;
        let mut status = json!({"since": since, "owner": self.queue_owner(task)});
        if let Some(queued) = queued {
            let position = match queued.project {
                Some(_) => 1 + self.earlier_in_queue(task_id, &queued, |_| true).len(),
                None => 1,
            };
            status["model"] = json!(queued.model_key);
            status["position"] = json!(position);
        }
        if let Some(held) = held {
            if held.reason == crate::routing_wait::PAID_CHOICE {
                let plans = held
                    .evidence
                    .as_deref()
                    .map_or_else(Vec::new, crate::routing_cooldown::launch_wait_paid_plans);
                status["paidPlans"] = json!(plans);
            }
            status["reason"] = json!(held.reason);
            if let Some(next) = held.next_try_at_ms {
                status["nextTryAt"] = json!(next);
            }
        }
        Some(status)
    }

    pub fn queue_owner(&self, task: &ManagerTaskRecord) -> Option<String> {
        self.queue_owner_session(task.parent_session_id.as_deref()?)
    }

    fn queue_owner_session(&self, session: &str) -> Option<String> {
        use prefrontal_core_store::agent_registry::ResolveSessionAgent;
        match self
            .ctx
            .store
            .resolve_live_agent_id_by_session_id(session)
            .ok()?
        {
            ResolveSessionAgent::Live(agent) => Some(agent),
            ResolveSessionAgent::NotFound => Some(session.to_string()),
            ResolveSessionAgent::Ambiguous => None,
        }
    }

    pub fn log_work_show_broca_status_failure_once(&self, task_id: &str, error: &str) {
        static WARNED: std::sync::OnceLock<std::sync::atomic::AtomicBool> =
            std::sync::OnceLock::new();
        if WARNED
            .get_or_init(Default::default)
            .compare_exchange(
                false,
                true,
                std::sync::atomic::Ordering::SeqCst,
                std::sync::atomic::Ordering::SeqCst,
            )
            .is_ok()
        {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: work.show Broca run.status failed for {task_id}: {error}"
            );
        }
    }

    pub fn clear_work_show_broca_step(shown: &mut Value, task_id: &str) {
        if let Some(execution) = shown
            .get_mut("executions")
            .and_then(Value::as_array_mut)
            .and_then(|executions| {
                executions.iter_mut().find(|execution| {
                    execution.get("backgroundTaskId").and_then(Value::as_str) == Some(task_id)
                })
            })
            .and_then(Value::as_object_mut)
        {
            execution.remove("modelStep");
            execution.remove("brocaRunActive");
        }
    }

    pub(crate) async fn attach_routing_decisions(
        &self,
        shown: &mut Value,
        plan: &crate::task_lifecycle::show_read::ReadPlan,
    ) {
        let Some(executions) = shown.get_mut("executions").and_then(Value::as_array_mut) else {
            return;
        };
        let reads = executions
            .iter()
            .enumerate()
            .filter_map(|(index, execution)| {
                let routing = execution.get("routing")?;
                let decision_id = routing
                    .get("selectionDecisionID")
                    .and_then(Value::as_str)
                    .or_else(|| routing.get("decisionID").and_then(Value::as_str))?;
                Some(async move {
                    let recorder = &self.ctx.route_cooldown_recorder;
                    let bound = execution["backgroundTaskId"]
                        .as_str()
                        .and_then(|id| plan.routing_projects.get(id))
                        .and_then(|project| recorder.for_project(project));
                    let recorder = bound.as_ref().unwrap_or(recorder);
                    (index, recorder.explain_decision(decision_id).await)
                })
            });
        // A routing outage must not hide the durable work header or its pending asks.
        if let Ok(records) = tokio::time::timeout(
            Duration::from_secs(2),
            futures_util::future::join_all(reads),
        )
        .await
        {
            for (index, record) in records {
                if let Ok(record) = record {
                    executions[index]["routingDecision"] = json!({
                        "policyRevision": record.get("policyRevision"),
                        "alsoAdequate": record.pointer("/why/score/alsoAdequate"),
                    });
                }
            }
        }
    }

    pub fn routing_wait_for_task(&self, task_id: &str) -> Option<crate::routing_wait::RoutingWait> {
        if let Some(wait) = self
            .ctx
            .store
            .get_task(task_id)
            .ok()
            .flatten()
            .as_ref()
            .and_then(crate::routing_wait::held_routing_readiness)
        {
            return Some(wait);
        }
        self.ctx
            .store
            .routing_wait_for_task(task_id)
            .ok()
            .flatten()
            .and_then(|raw| crate::routing_wait::RoutingWait::from_error_json(Some(&raw)))
    }

    pub fn launch_reply_with_routing_wait(&self, mut reply: Value, task_id: &str) -> Value {
        if let Ok(Some(task)) = self.ctx.store.get_task(task_id) {
            if let Some(model) = task
                .model_json
                .as_deref()
                .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            {
                reply["selectedModel"] = model;
            }
        }
        if let Some(wait) = self.routing_wait_for_task(task_id) {
            reply["state"] = json!("waiting");
            reply["reason"] = json!(wait.reason);
            reply["retryAt"] = json!(wait.retry_at);
            reply["note"] = json!(
                super::work_service_launch::launch_readiness_note(&wait.reason)
                    .map(str::to_owned)
                    .unwrap_or_else(|| wait.message())
            );
        }
        reply
    }

    pub fn work_surface_terminal_delivery(
        results: &[TaskResultRecord],
        run_started_at: i64,
    ) -> Value {
        if results
            .last()
            .is_none_or(|result| !crate::delivery::current_run_delivery(result, run_started_at))
        {
            let mut delivery = json!({"historicalDelivery": crate::delivery::work_surface_delivery_projection(results)});
            delivery["currentRunDelivery"] = json!("missing");
            delivery["currentRunStartedAt"] = json!(run_started_at);
            delivery["declaredOrdinal"] = json!(results.last().map(|_| results.len()));
            delivery["declaredAt"] = json!(results.last().map(|r| r.snapshotted_at));
            delivery["revisionStatus"] = json!(match results.last() {
                Some(result) => format!(
                    "declared: {} (prior run, captured at {}); current run: missing",
                    results.len(),
                    result.snapshotted_at
                ),
                None => "declared: none; current run: missing".to_string(),
            });
            return delivery;
        }
        crate::delivery::work_surface_delivery_projection(results)
    }

    pub fn work_surface_pending_revision(results: &[TaskResultRecord], requested_at: i64) -> Value {
        let mut delivery = crate::delivery::work_surface_delivery_projection(results);
        if !delivery.is_object() {
            return delivery;
        }
        delivery["awaitingFollowUpDelivery"] = json!(true);
        delivery["currentRunDelivery"] = json!("missing");
        delivery["revisionRequestedAt"] = json!(requested_at);
        delivery["revisionStatus"] = json!(format!(
            "revision requested at {requested_at}; awaiting follow-up delivery"
        ));
        delivery
    }

    // Admission uses its own durable marker namespace; pool quarantine remains
    // independently owned by worktree_pool_disabled (including its outage policy).
    // A durable pool marker also proves the project was observed with multiple
    // roots before admission markers were introduced; preserve that history.
    pub fn root_admission_is_sticky(
        &self,
        root: &str,
        project: Option<&str>,
    ) -> Result<bool, ManagerOpError> {
        crate::task_lifecycle::launch_admission::root_admission_is_sticky(
            self.ctx.store.as_ref(),
            root,
            project,
        )
        .map_err(ManagerOpError::store)
    }

    async fn remember_root_admission_policy(
        &self,
        root: &str,
    ) -> Result<Option<String>, ManagerOpError> {
        let mut resolved_project = None;
        let consumer = &self.ctx.projects_consumer;
        {
            let mut query = root.to_string();
            for _ in 0..2 {
                let answer = tokio::time::timeout(
                    Duration::from_secs(3),
                    consumer.resolve_admission(&query, None),
                )
                .await;
                if let Ok(crate::projects_consumer::ProjectAdmission::Resolved {
                    project_id,
                    mut scope,
                    ..
                }) = answer
                {
                    resolved_project = Some(project_id.clone());
                    if scope.root_records.is_none() {
                        scope = crate::task_lifecycle::launch_admission::legacy_project_scope(
                            consumer.load().as_ref(),
                            &query,
                            &project_id,
                            &scope,
                        )
                        .await
                        .map_err(crate::task_lifecycle::launch_admission::manager_error)?;
                    }
                    crate::task_lifecycle::launch_admission::remember_root_approval_policy(
                        self.ctx.store.as_ref(),
                        &project_id,
                        &scope,
                        now_ms(),
                    )
                    .map_err(ManagerOpError::store)?;
                    if let Some(source) = scope.source_root {
                        query = source;
                        continue;
                    }
                }
                break;
            }
        }
        Ok(resolved_project)
    }

    pub async fn admit_launch_root(
        &self,
        directory: &str,
        target: Option<&str>,
        eligible: bool,
        parent: Option<&crate::worktree::TaskWorktree>,
    ) -> Result<Option<crate::task_lifecycle::launch_admission::Admission>, ManagerOpError> {
        let consumer = &self.ctx.projects_consumer;
        if eligible {
            self.remember_root_admission_policy(target.unwrap_or(directory))
                .await?;
        }
        let inherited = parent.and_then(|w| w.execution_binding.as_ref());
        let required =
            self.root_admission_is_sticky(directory, inherited.map(|b| b.project_id.as_str()))?;
        let mut admission = crate::task_lifecycle::launch_admission::admit(
            consumer,
            directory,
            target,
            eligible,
            parent.is_some(),
            inherited,
            required,
        )
        .await
        .map_err(crate::task_lifecycle::launch_admission::manager_error)?;
        if let Some(a) = &admission {
            let key = format!("root_admission_required:project:{}", a.project_id);
            let sticky = self.root_admission_is_sticky(&a.registered_root, Some(&a.project_id))?;
            if sticky && !a.gated {
                admission = crate::task_lifecycle::launch_admission::admit(
                    consumer,
                    directory,
                    target,
                    eligible,
                    parent.is_some(),
                    inherited,
                    true,
                )
                .await
                .map_err(crate::task_lifecycle::launch_admission::manager_error)?;
            }
            if admission.as_ref().is_some_and(|a| a.gated) {
                self.ctx
                    .store
                    .save_module_config(&key, "true", now_ms())
                    .map_err(|e| ManagerOpError::store(e.to_string()))?;
                let a = admission.as_ref().unwrap();
                self.ctx
                    .store
                    .save_module_config(
                        &format!("root_admission_required:root:{}", a.registered_root),
                        "true",
                        now_ms(),
                    )
                    .map_err(|e| ManagerOpError::store(e.to_string()))?;
            }
        }
        Ok(admission)
    }

    pub async fn revalidate_task_root(
        &self,
        task: &ManagerTaskRecord,
    ) -> Result<(), ManagerOpError> {
        self.revalidate_task_root_for_readiness(
            task,
            crate::worktree_runtime::WorktreeReadinessMode::NewStart,
        )
        .await
    }

    pub async fn revalidate_task_root_for_readiness(
        &self,
        task: &ManagerTaskRecord,
        mode: crate::worktree_runtime::WorktreeReadinessMode,
    ) -> Result<(), ManagerOpError> {
        let Some(wt) = parse_worktree(task) else {
            if !task
                .agent
                .as_deref()
                .is_some_and(crate::worktree::is_mason_worktree_eligible)
            {
                return Ok(());
            }
            let directory = task.parent_directory.as_deref().ok_or_else(|| {
                crate::task_lifecycle::launch_admission::manager_error(
                    crate::task_lifecycle::launch_admission::refusal(
                        "execution_binding_unverifiable",
                        "unknown",
                        "missing execution source",
                        "unknown",
                    ),
                )
            })?;
            let policy = &self.ctx.projects_consumer;
            let project_id = self.remember_root_admission_policy(directory).await?;
            let required = self.root_admission_is_sticky(directory, project_id.as_deref())?;
            let admission = crate::task_lifecycle::launch_admission::recheck_admission(
                policy, directory, None, true, false, None, required, mode,
            )
            .await
            .map_err(crate::task_lifecycle::launch_admission::manager_error)?;
            if admission.as_ref().is_some_and(|a| a.gated) {
                return Err(crate::task_lifecycle::launch_admission::manager_error(
                    crate::task_lifecycle::launch_admission::refusal(
                        "execution_binding_unverifiable",
                        directory,
                        "missing worktree binding",
                        "unknown",
                    ),
                ));
            }
            return Ok(());
        };
        let resolved_project = self.remember_root_admission_policy(&wt.repo_root).await?;
        let a = crate::task_lifecycle::launch_admission::recheck_admission(
            &self.ctx.projects_consumer,
            &wt.repo_root,
            None,
            true,
            wt.execution_binding
                .as_ref()
                .is_some_and(|b| b.root != wt.repo_root),
            wt.execution_binding.as_ref(),
            self.root_admission_is_sticky(
                &wt.repo_root,
                resolved_project
                    .as_deref()
                    .or(wt.project_id_hint.as_deref()),
            )?,
            mode,
        )
        .await
        .map_err(crate::task_lifecycle::launch_admission::manager_error)?
        .expect("worktree admission");
        if a.gated && (wt.execution_binding.is_none() || wt.execution_binding != a.binding) {
            return Err(crate::task_lifecycle::launch_admission::manager_error(
                crate::task_lifecycle::launch_admission::refusal(
                    "execution_binding_unverifiable",
                    &wt.repo_root,
                    "missing or stale",
                    "unknown",
                ),
            ));
        }
        if a.gated {
            let binding = a.binding.expect("gated admission has binding");
            tokio::task::spawn_blocking(move || {
                crate::task_lifecycle::launch_admission::verify_git_identity(&a.source, &binding)
            })
            .await
            .map_err(|e| ManagerOpError::store(e.to_string()))?
            .map_err(crate::task_lifecycle::launch_admission::manager_error)?;
        }
        Ok(())
    }

    pub(super) async fn require_task_launch_approval(
        &self,
        task: &ManagerTaskRecord,
        fallback_directory: Option<&str>,
    ) -> Result<(), ManagerOpError> {
        use crate::task_lifecycle::launch_admission::{
            manager_error, refusal, require_folder_approval,
        };
        let worktree = parse_worktree(task);
        let binding = worktree
            .as_ref()
            .and_then(|worktree| worktree.execution_binding.as_ref());
        let folder = worktree
            .as_ref()
            .map(|worktree| worktree.repo_root.as_str())
            .or(task.parent_directory.as_deref())
            .or(fallback_directory)
            .ok_or_else(|| {
                manager_error(refusal(
                    "project_identity_unavailable",
                    "unknown",
                    "missing execution source",
                    "unknown",
                ))
            })?;
        require_folder_approval(
            &self.ctx.projects_consumer,
            folder,
            binding.map(|binding| binding.project_id.as_str()),
            false,
        )
        .await
        .map_err(manager_error)?;
        Ok(())
    }

    pub async fn revalidate_adopted_launch(
        &self,
        task: &ManagerTaskRecord,
        requested: Option<&crate::task_lifecycle::launch_admission::Admission>,
        target: Option<&str>,
    ) -> Result<(), ManagerOpError> {
        if let (Some(target), Some(parent_session)) = (target, task.parent_session_id.as_deref()) {
            let parent = self
                .ctx
                .store
                .get_task_by_session(parent_session)
                .map_err(|e| ManagerOpError::store(e.to_string()))?;
            if parent.as_ref().and_then(parse_worktree).is_some() {
                return Err(crate::task_lifecycle::launch_admission::manager_error(
                    crate::task_lifecycle::launch_admission::refusal(
                        "nested_launch_explicit_root",
                        target,
                        "inherited parent binding",
                        "unknown",
                    ),
                ));
            }
        }
        if let Some(wt) = parse_worktree(task) {
            let requested_root = requested
                .map(|a| {
                    a.binding
                        .as_ref()
                        .map_or(a.source.as_str(), |binding| binding.root.as_str())
                })
                .or(target);
            if requested_root.is_some_and(|root| {
                std::fs::canonicalize(root).ok() != std::fs::canonicalize(&wt.repo_root).ok()
            }) {
                return Err(crate::task_lifecycle::launch_admission::manager_error(
                    crate::task_lifecycle::launch_admission::refusal(
                        "adoption_root_mismatch",
                        requested_root.unwrap(),
                        "different execution root",
                        "unknown",
                    ),
                ));
            }
        } else if target.is_some() {
            return Err(crate::task_lifecycle::launch_admission::manager_error(
                crate::task_lifecycle::launch_admission::refusal(
                    "target_root_on_non_worktree_agent",
                    target.unwrap(),
                    "no worktree",
                    "unknown",
                ),
            ));
        }
        self.revalidate_task_root(task).await?;
        Ok(())
    }

    /// Resolve caller-scoped launch ownership before the work tool creates an item.
    /// This read prevents a content-identical retry from leaving a second graph item.
    pub async fn task_lifecycle_adopt_operator_launch(
        &self,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        ManagerOpError::require_current_computer(&self.ctx.store)?;
        let parent_session_id = req_str(&params, "parentSessionId")?;
        let launch_idempotency_key = req_str(&params, "launchIdempotencyKey")?;
        if launch_idempotency_key.is_empty() || launch_idempotency_key.len() > 256 {
            return Err(ManagerOpError::invalid(
                "launchIdempotencyKey must be non-empty and at most 256 bytes",
            ));
        }
        if params.get("resolveOutcome").and_then(Value::as_bool) == Some(true) {
            // Receipt resolution must not run filesystem/root revalidation under
            // the short read budget, or exclude executions that already failed.
            let receipt = self
                .ctx
                .store
                .operator_launch_receipt(&parent_session_id, &launch_idempotency_key)
                .map_err(ManagerOpError::from_launch_store)?;
            // An earlier launch under the same key (one already settled, or a
            // retry that already failed) is not this call's outcome. A caller that
            // names its proposed task id or start time accepts only that task, or
            // one recorded after the call started (a racing launch it adopted).
            let proposed = opt_str(&params, "proposedBackgroundTaskId");
            let not_before = params.get("notBefore").and_then(Value::as_i64);
            let receipt = receipt.filter(|task| {
                (proposed.is_none() && not_before.is_none())
                    || proposed.as_deref() == Some(task.background_task_id.as_str())
                    || not_before.is_some_and(|at| task.time_created >= at)
            });
            return match receipt {
                Some(task) => {
                    let item_id = self
                        .ctx
                        .store
                        .work_item_for_execution(&task.background_task_id)
                        .map_err(|error| ManagerOpError::store(error.to_string()))?;
                    Ok(
                        json!({"ok": true, "outcome": "created", "backgroundTaskId": task.background_task_id,
                        "workItemId": item_id, "state": task.task_state.unwrap_or(task.status_snapshot), "sessionId": task.session_id}),
                    )
                }
                None => Ok(json!({"ok": true, "outcome": "not_created"})),
            };
        }
        let Some(existing) = self
            .ctx
            .store
            .adopt_operator_launch(&parent_session_id, &launch_idempotency_key)
            .map_err(ManagerOpError::from_launch_store)?
        else {
            return Ok(json!({ "ok": true, "adopted": false }));
        };
        self.revalidate_adopted_launch(&existing, None, opt_str(&params, "targetRoot").as_deref())
            .await?;
        let original_work_item_id = self
            .ctx
            .store
            .work_item_for_execution(&existing.background_task_id)
            .map_err(|error| ManagerOpError::store(error.to_string()))?;
        let model = model_key_from_json(existing.model_json.as_deref());
        self.working_set.remember(&existing);
        Ok(self.launch_reply_with_routing_wait(
            adopted_launch_reply(&existing, &model, original_work_item_id.as_deref()),
            &existing.background_task_id,
        ))
    }

    /// A caller-owned model without a decision still needs a pin admission on
    /// the spending worker's scope before its first runner send.
    pub async fn complete_frozen_launch_decision(
        &self,
        params: &mut Value,
        workload: &str,
        substrate: WorkerSubstrate,
        task_id: &str,
        work_item: Option<&str>,
        parent: &str,
    ) -> Result<(), ManagerOpError> {
        if params["routing"]["decisionID"].is_string()
            || params["routing"]["decisionId"].is_string()
        {
            return Ok(());
        }
        let Some(frozen) = params
            .get("model")
            .filter(|model| !model.is_null())
            .cloned()
        else {
            return Ok(());
        };
        let route = params["routing"]["routeKey"]
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| model_key_from_json(Some(&frozen.to_string())));
        if route.is_empty() {
            return Err(ManagerOpError::invalid("pinned launch names no route"));
        }
        let mut routing = params
            .get("routing")
            .filter(|value| value.is_object())
            .cloned()
            .unwrap_or_else(|| json!({}));
        if routing.get("requirements").is_none() {
            routing["requirements"] = json!({"iq":0,"eq":0});
        }
        if routing.get("consumer").is_none() {
            routing["consumer"] = json!(match workload {
                "mason" => prefrontal_core::module_name!(".mason"),
                "explore" | "librarian" => prefrontal_core::module_name!(".sidekick"),
                "athena" => prefrontal_core::module_name!(".athena"),
                "lab" => prefrontal_core::module_name!(".lab"),
                _ => prefrontal_core::module_name!(".wake"),
            });
        }
        let completion = (workload == BROCA_MASON_WORKLOAD).then_some(CompletionKind::SubmitTool);
        let mut input = routing_select_input(
            &routing,
            Some(task_id.into()),
            work_item.map(str::to_owned),
            Some(parent.into()),
            completion,
        )
        .ok_or_else(|| ManagerOpError::invalid("pinned launch requires routing demand"))?;
        input.run_on(substrate);
        if routing["spendWaitingLaunch"] == true {
            input.cost = None;
        }
        let mut pin = json!({"model":route});
        if let Some(variant) = frozen.get("variant") {
            pin["variant"] = variant.clone();
        }
        input.pin = Some(pin);
        // A frozen model may be one routing chose earlier and this launch is
        // re-admitting; only a model the caller named counts as a user pin.
        if routing.get("modelPin").and_then(Value::as_str).is_some() {
            input.pin_origin = Some(cortexkit_role_routing::select::PinOrigin::User);
        }
        input.pin_fallback = None;
        let selected = match self
            .ctx
            .route_cooldown_recorder
            .select_route_pin_only(input)
            .await
        {
            Ok(crate::routing_cooldown::PinOnlySelection::Admitted(selected)) => selected,
            Ok(crate::routing_cooldown::PinOnlySelection::Rejected(refusal)) => {
                if let Some(evidence) = refusal.capacity_selection_evidence() {
                    params["_routing_launch_error"] = json!(evidence);
                }
                return Err(ManagerOpError::executor(
                    crate::routing_wait::pinned_route_rejected_message(&route, &refusal.cause),
                ));
            }
            Err(error) => {
                params["_routing_launch_error"] = json!(error);
                return Err(ManagerOpError::executor(
                    "routing_unavailable: this work is pinned to one model, and routing couldn't be reached to admit it. Prefrontal retries when routing answers.",
                ));
            }
        };
        let chosen: Value = serde_json::from_str(&selected_model_json(&selected.selected))
            .map_err(|error| ManagerOpError::executor(error.to_string()))?;
        if selected.decision_surface == crate::routing_cooldown::DecisionSurface::V1 {
            self.ctx
                .store
                .routing_report_register_decision(
                    &selected.decision_id,
                    selected.selected.prompt_params["project_id"].as_str(),
                    now_ms(),
                )
                .map_err(ManagerOpError::store)?;
        }
        if !crate::routing_report::frozen_model_matches(&frozen, &chosen) {
            let report = serde_json::to_string(&crate::routing_report::end_report(
                &selected.decision_id,
                RouteOutcome::Cancelled,
                None,
            ))
            .map_err(|error| ManagerOpError::executor(error.to_string()))?;
            self.ctx
                .store
                .routing_report_end(
                    &selected.decision_id,
                    &format!("pin:{task_id}"),
                    task_id,
                    &report,
                    now_ms(),
                    0,
                    false,
                )
                .map_err(ManagerOpError::store)?;
            return Err(ManagerOpError::executor("pinned_route_refused: routing's admitted choice differs from the frozen model, variant, runner or service tier"));
        }
        params["model"] = chosen.clone();
        if params.get("initialPrompt").is_some_and(Value::is_object) {
            params["initialPrompt"]["model"] = chosen;
        }
        crate::routing_cooldown::persist_selection_project(&mut routing, &selected);
        routing["decisionID"] = json!(selected.decision_id);
        routing["decisionSurface"] = json!(selected.decision_surface);
        routing["routeKey"] = json!(selected.selected.route_key);
        params["routing"] = routing;
        Ok(())
    }

    /// The host selects a model before core chooses the worker substrate.
    /// Reapply the explicit model pin on that substrate and save routing's
    /// `runner` (native model and credential pin) for the worker's later sends.
    pub async fn complete_mason_launch_pin(
        &self,
        params: &mut Value,
        workload: &str,
        substrate: WorkerSubstrate,
        task_id: &str,
        work_item_id: Option<&str>,
        parent_session_id: &str,
    ) -> Result<(), ManagerOpError> {
        if workload != BROCA_MASON_WORKLOAD {
            return Ok(());
        }
        let Some(pin) = params
            .pointer("/routing/modelPin")
            .and_then(Value::as_str)
            .map(str::to_owned)
        else {
            return Ok(());
        };
        let mut input = routing_select_input(
            &params["routing"],
            Some(task_id.into()),
            work_item_id.map(str::to_owned),
            Some(parent_session_id.into()),
            Some(CompletionKind::SubmitTool),
        )
        .ok_or_else(|| {
            ManagerOpError::invalid("pinned mason launch requires routing requirements")
        })?;
        input.target_agent = "mason".into();
        input.substrate = Some(substrate);
        input.pin_origin = Some(cortexkit_role_routing::select::PinOrigin::User);
        let selected = self
            .ctx
            .route_cooldown_recorder
            .select_pinned_route(input, &pin)
            .await
            .map_err(|error| {
                params["_routing_launch_error"] = json!(error.clone().selection_evidence());
                match error {
                    crate::routing_cooldown::PoolCallError::Refused { code, message, .. } => {
                        ManagerOpError {
                            code: if code == "provider_requires_runner_pin" {
                                "provider_requires_runner_pin"
                            } else {
                                "pinned_route_refused"
                            },
                            message: format!("{code}: {message}"),
                        }
                    }
                    error => ManagerOpError::executor(format!("pinned_route_unavailable: {error}")),
                }
            })?;
        let model: Value = serde_json::from_str(&selected_model_json(&selected.selected))
            .map_err(|error| ManagerOpError::executor(error.to_string()))?;
        params["model"] = model.clone();
        if params.get("initialPrompt").is_some_and(Value::is_object) {
            params["initialPrompt"]["model"] = model;
        }
        params["routing"]["routeKey"] = json!(selected.selected.route_key);
        crate::routing_cooldown::persist_selection_project(&mut params["routing"], &selected);
        params["routing"]["decisionID"] = json!(selected.decision_id);
        params["routing"]["decisionSurface"] = json!(selected.decision_surface);
        Ok(())
    }

    /// Copy providers that refused this item's brief into routing.excludedRouteKeys
    /// so automatic model changes keep them excluded. Repair stale selections before
    /// recording a task, unless the item's creator opts in with a replacement prompt.
    ///
    /// Returns the refusals now excluded for this launch (none when the owner
    /// re-allowed them), for the Broca mason selection that follows.
    ///
    /// A Broca mason is not selected here. Core selects every unpinned Broca
    /// mason over the routes Broca serves (`route_unpinned_broca_mason`), and a
    /// retry must select exactly as a fresh launch does, minus the refused
    /// providers. Selecting here instead sent a host-run request judged on the
    /// launching head's model list, which routing refused as "no connected
    /// providers" whenever that list was empty.
    pub async fn apply_policy_refusal_retry_routing(
        &self,
        params: &mut Value,
        item: Option<&str>,
        task_id: &str,
        workload: &str,
        substrate: WorkerSubstrate,
    ) -> Result<Vec<prefrontal_core::manager::provider_policy::ProviderPolicyRefusal>, ManagerOpError>
    {
        let opted_in = params.get("retryRefusedProvider").and_then(Value::as_bool) == Some(true);
        if opted_in && opt_str(params, "prompt").is_none_or(|prompt| prompt.trim().is_empty()) {
            return Err(ManagerOpError {
                code: "retry_refused_provider_requires_prompt",
                message: "retry_refused_provider requires a new nonblank prompt".into(),
            });
        }
        if opted_in && item.is_none() {
            return Err(ManagerOpError {
                code: "retry_refused_provider_requires_item",
                message: "retry_refused_provider requires an existing work item".into(),
            });
        }
        let Some(item) = item else {
            return Ok(Vec::new());
        };
        let refusals = self
            .ctx
            .store
            .work_policy_refusals(item)
            .map_err(ManagerOpError::store)?;
        if opted_in {
            let owner = self
                .ctx
                .store
                .get_item(item)
                .map_err(|error| ManagerOpError::store(error.to_string()))?
                .and_then(|item| item.created_by);
            let caller = opt_str(params, "parentSessionId");
            if owner.is_none() || owner != caller {
                return Err(ManagerOpError {
                    code: "retry_refused_provider_not_owner",
                    message: "only the item's owner may re-allow refused providers".into(),
                });
            }
            let mut routing = params
                .get("routing")
                .filter(|value| value.is_object())
                .cloned()
                .unwrap_or_else(|| json!({}));
            let mut exclusions = string_array(&routing, "excludedRouteKeys");
            exclusions.retain(|key| !refusals.iter().any(|refusal| &refusal.provider == key));
            routing["excludedRouteKeys"] = json!(exclusions);
            // Keep the override and audit in this task's routing_json: resuming
            // the task after a restart must keep these providers eligible, while
            // a later execution still consults the item's refusal records.
            routing["providerPolicyRetry"] = json!({
                "providers": refusals.iter().map(|refusal| &refusal.provider).collect::<Vec<_>>(),
                "allowedAt": now_ms(), "allowedBy": caller,
            });
            params["routing"] = routing;
            return Ok(Vec::new());
        }
        if refusals.is_empty() {
            return Ok(refusals);
        }
        for refusal in &refusals {
            self.ctx
                .store
                .record_work_policy_refusal(item, refusal)
                .map_err(ManagerOpError::store)?;
        }
        let mut routing = params
            .get("routing")
            .filter(|value| value.is_object())
            .cloned()
            .unwrap_or_else(|| json!({}));
        let mut exclusions = string_array(&routing, "excludedRouteKeys");
        for refusal in &refusals {
            if !exclusions.contains(&refusal.provider) {
                exclusions.push(refusal.provider.clone());
            }
        }
        routing["excludedRouteKeys"] = json!(exclusions);
        let model = params.get("model").cloned().unwrap_or(Value::Null);
        let provider = model.get("providerID").and_then(Value::as_str).or_else(|| {
            model
                .as_str()?
                .split_once('/')
                .map(|(provider, _)| provider)
        });
        let refused_model = provider
            .is_none_or(|provider| refusals.iter().any(|refusal| refusal.provider == provider));
        // A pinned Broca mason runs its pin (`complete_mason_launch_pin`), as a
        // fresh pinned launch does; no selection here could change that.
        let pinned = routing.get("modelPin").and_then(Value::as_str).is_some();
        if workload == BROCA_MASON_WORKLOAD && substrate == WorkerSubstrate::Broca {
            if refused_model && !pinned {
                if routing.get("requirements").is_none() {
                    return Err(ManagerOpError::invalid("provider_policy_refusal: retry requires routing requirements to select a different provider"));
                }
                // Drop the refused model, including any runner an earlier core
                // selection attached, so the Broca selection always runs.
                params["model"] = Value::Null;
            }
            params["routing"] = routing;
            return Ok(refusals);
        }
        if refused_model {
            let completion =
                (workload == BROCA_MASON_WORKLOAD).then_some(CompletionKind::SubmitTool);
            let input = routing_select_input(&routing, Some(task_id.to_string()), Some(item.to_string()), opt_str(params, "parentSessionId"), completion)
                .ok_or_else(|| ManagerOpError::invalid("provider_policy_refusal: retry requires routing requirements to select a different provider"))?;
            let preferences =
                (!pinned && input.pin.is_none()).then_some(self.routing_preferences.as_ref());
            let selected = crate::routing_wait::retry_read_with_preferences(
                tokio::time::Instant::now()
                    + Duration::from_millis(crate::routing_wait::MAX_ROUTING_WAIT_MS as u64),
                preferences,
                || self.ctx.route_cooldown_recorder.select_route(input.clone()),
                || async {
                    let store = self.ctx.store.clone();
                    let task_id = task_id.to_owned();
                    tokio::task::spawn_blocking(move || {
                        store
                            .worker_selection_hint_owner_awake(&task_id)
                            .unwrap_or(false)
                    })
                    .await
                    .unwrap_or(false)
                },
            )
            .await
            .map_err(|error| {
                params["_routing_launch_error"] = json!(&error);
                ManagerOpError::executor(error)
            })?;
            let model: Value = serde_json::from_str(&selected_model_json(&selected.selected))
                .map_err(|error| ManagerOpError::executor(error.to_string()))?;
            if model
                .get("providerID")
                .and_then(Value::as_str)
                .is_none_or(|provider| refusals.iter().any(|refusal| refusal.provider == provider))
            {
                return Err(ManagerOpError::invalid("provider_policy_refusal: routing did not select a different provider; no retry was launched"));
            }
            routing["routeKey"] = json!(selected.selected.route_key);
            crate::routing_cooldown::persist_selection_project(&mut routing, &selected);
            routing["decisionID"] = json!(selected.decision_id);
            routing["decisionSurface"] = json!(selected.decision_surface);
            params["model"] = model.clone();
            if params.get("initialPrompt").is_some_and(Value::is_object) {
                params["initialPrompt"]["model"] = model;
            }
        }
        params["routing"] = routing;
        Ok(refusals)
    }

    pub fn routing_preferences_changed(&self, hint_at: i64) {
        self.routing_preferences.send_replace(hint_at);
    }

    /// When routing last said that the providers and accounts it can use, or the person's
    /// choices about them, have changed.
    pub(super) fn supply_changed_at(&self) -> i64 {
        *tokio::sync::watch::Sender::borrow(&self.routing_preferences)
    }

    /// Exclude, from a retry of `item`, the route that refused the item's
    /// previous execution with a permanent model-side request refusal (see
    /// `BrocaModelRefusal`). The previous execution is the one a continuation
    /// names, else the item's newest execution other than this launch's own
    /// `task_id`. A pinned retry keeps its pin and excludes nothing: core never
    /// swaps a model the owner pinned. The exclusion is saved in the launch's
    /// routing record, so later reselections of this worker keep it too.
    pub fn exclude_model_refusal_route_on_retry(
        &self,
        params: &mut Value,
        item: Option<&str>,
        task_id: &str,
    ) -> Result<(), ManagerOpError> {
        let Some(item) = item else {
            return Ok(());
        };
        if !params.get("routing").is_some_and(Value::is_object)
            || params
                .pointer("/routing/modelPin")
                .and_then(Value::as_str)
                .is_some()
        {
            return Ok(());
        }
        let previous = match opt_str(params, "continueFrom") {
            Some(previous) => Some(previous),
            None => self
                .ctx
                .store
                .executions(item)
                .map_err(ManagerOpError::store)?
                .into_iter()
                .filter(|id| id != task_id)
                .last(),
        };
        let Some(previous) = previous else {
            return Ok(());
        };
        let Some(route) = self
            .ctx
            .store
            .get_task(&previous)
            .map_err(ManagerOpError::store)?
            .as_ref()
            .and_then(model_refusal_route)
        else {
            return Ok(());
        };
        let mut exclusions = string_array(&params["routing"], "excludedRouteKeys");
        if !exclusions.contains(&route) {
            exclusions.push(route);
        }
        params["routing"]["excludedRouteKeys"] = json!(exclusions);
        Ok(())
    }

    pub fn standalone_retry_root(
        &self,
        item_id: Option<&str>,
    ) -> Result<Option<String>, ManagerOpError> {
        let Some(item_id) = item_id else {
            return Ok(None);
        };
        if self
            .ctx
            .store
            .work_item_campaign(item_id)
            .map_err(ManagerOpError::store)?
            .is_some()
        {
            return Ok(None);
        }
        let item = self
            .ctx
            .store
            .get_item(item_id)
            .map_err(ManagerOpError::store)?;
        if let Some(root) = item
            .as_ref()
            .and_then(|item| item.run_defaults.as_ref())
            .and_then(|defaults| defaults.get("root"))
            .and_then(Value::as_str)
        {
            return Ok(Some(root.to_string()));
        }
        // Older leaves have no saved run defaults. Their previous checkout still
        // records the repository; the calling session's directory is not a retry root.
        let executions = self
            .ctx
            .store
            .executions(item_id)
            .map_err(ManagerOpError::store)?;
        let previous = executions
            .last()
            .map(|id| self.ctx.store.get_task(id))
            .transpose()
            .map_err(ManagerOpError::store)?
            .flatten();
        Ok(previous
            .as_ref()
            .and_then(parse_worktree)
            .map(|worktree| worktree.repo_root))
    }

    /// Decide whether a work-run retry of `item_id` may record a new execution.
    ///
    /// Every existing execution of the item is checked, not only the newest: an older one
    /// can still be running after a later never-started retry was queued. Any execution
    /// that is starting, running, detached or otherwise not terminal refuses the retry
    /// with `execution_live`, steering the caller to `work(prompt)` on that execution.
    /// Refusing (rather than steering the live worker from `run`) keeps `run`'s meaning
    /// intact: a run may change iq, model, base or the brief, which a steer cannot carry.
    ///
    /// A `pending` execution counts as never started only while this call can take it
    /// out of the launch queue itself. The removal happens under the queue lock, and the
    /// execution is marked as a start in flight under that same lock, so neither the
    /// promote pass nor the orphaned-pending reconciler can start it while this retry
    /// holds it. A pending execution that is no longer queued is being started by the
    /// promote pass (or claimed by a concurrent retry) and refuses like a live one.
    pub fn claim_retry_supersede(
        &self,
        item_id: &str,
        new_task_id: &str,
    ) -> Result<Result<SupersedeClaim, Value>, ManagerOpError> {
        let mut claim = SupersedeClaim {
            queued: Arc::clone(&self.queued),
            starts_in_flight: Arc::clone(&self.starts_in_flight),
            claimed: Vec::new(),
            cancelled: std::collections::HashSet::new(),
        };
        if self
            .ctx
            .store
            .work_item_campaign(item_id)
            .map_err(ManagerOpError::store)?
            .is_some()
        {
            return Ok(Ok(claim));
        }
        for id in self
            .ctx
            .store
            .executions(item_id)
            .map_err(ManagerOpError::store)?
        {
            if id == new_task_id {
                continue;
            }
            let Some(task) = self
                .ctx
                .store
                .get_task(&id)
                .map_err(ManagerOpError::store)?
            else {
                continue;
            };
            let state = task
                .task_state
                .clone()
                .unwrap_or_else(|| task.status_snapshot.clone());
            if is_terminal_state_token(&state) || task.finalized_at.is_some() {
                continue;
            }
            // A worker parked after a host crash or an exhausted fleet-resume cap waits for
            // the head; an explicit run is how the head continues its preserved work.
            if crate::worker_liveness::host_crash::is_parked(&task) {
                continue;
            }
            let never_started = state == "pending"
                && task.started_at.is_none()
                && task.session_id.as_deref().is_none_or(str::is_empty);
            if never_started {
                let taken = {
                    let mut starts = self
                        .starts_in_flight
                        .lock()
                        .expect("starts_in_flight poisoned");
                    let mut queued = self.queued.lock().expect("queued poisoned");
                    let taken = (!starts.contains(&id)
                        && queued.get(&id).is_some_and(|entry| !entry.prompt))
                    .then(|| queued.remove(&id))
                    .flatten();
                    if taken.is_some() {
                        starts.insert(id.clone());
                    }
                    taken
                };
                if let Some(entry) = taken {
                    claim.claimed.push((id, entry, task));
                    continue;
                }
            }
            let status = if never_started {
                "pending, and its launch is already being claimed".to_string()
            } else {
                state.clone()
            };
            return Ok(Err(json!({
                "ok": false,
                "code": EXECUTION_LIVE,
                "error": format!("{EXECUTION_LIVE}: execution {id} of {item_id} is {status}; a retry now would run a second worker on the same item, so no new execution was launched. Send an addendum to the live worker with work(action=\"prompt\", id=\"{id}\", prompt=...), or cancel it with work(action=\"cancel\", id=\"{id}\") and then retry."),
                "liveExecution": id,
                "state": state,
            })));
        }
        Ok(Ok(claim))
    }

    pub fn standalone_retry_policy(
        &self,
        item_id: &str,
        task: &ManagerTaskRecord,
        look_back: bool,
    ) -> Result<StandaloneRetryPolicy, ManagerOpError> {
        let item = self
            .ctx
            .store
            .get_item(item_id)
            .map_err(ManagerOpError::store)?;
        let unsettled = self
            .ctx
            .store
            .work_execution_is_unsettled(item_id, &task.background_task_id)
            .map_err(ManagerOpError::store)?;
        let open_unsettled =
            item.is_some_and(|item| item.status == WorkItemStatus::Open) && unsettled;
        let declaration = self.standalone_retry_declaration(task)?;
        let mut policy = StandaloneRetryPolicy::classify(task, &declaration, open_unsettled);
        if !policy.preserve && Self::retry_has_unintegrated_commits(task, open_unsettled) {
            policy = policy.continued_for_unintegrated_commits();
        }
        // A failed attempt with no saved work must not hide earlier work. Edits,
        // unreadable worktrees and blocked declarations keep the newest attempt authoritative.
        if !look_back
            || !open_unsettled
            || !crate::task_lifecycle::state_token::is_unsuccessful_stored_state(
                task.public_state_token(),
            )
            || declaration["status"] == "blocked"
            || declaration["commit_sha"]
                .as_str()
                .is_some_and(|commit| !commit.is_empty())
            || Self::retry_has_or_may_have_work(task)
        {
            return Ok(policy);
        }
        let executions = self
            .ctx
            .store
            .executions(item_id)
            .map_err(ManagerOpError::store)?;
        let Some(index) = executions
            .iter()
            .position(|id| id == &task.background_task_id)
        else {
            return Ok(policy);
        };
        for id in executions[..index].iter().rev() {
            let Some(previous) = self.ctx.store.get_task(id).map_err(ManagerOpError::store)? else {
                continue;
            };
            let declaration = self.standalone_retry_declaration(&previous)?;
            let declared_commit = declaration["commit_sha"]
                .as_str()
                .filter(|commit| !commit.is_empty())
                .filter(|_| {
                    matches!(
                        declaration["status"].as_str(),
                        Some("completed" | "failed" | "blocked")
                    )
                });
            let unsettled = self
                .ctx
                .store
                .work_execution_is_unsettled(item_id, id)
                .map_err(ManagerOpError::store)?;
            let mut earlier = StandaloneRetryPolicy::classify(&previous, &declaration, unsettled);
            if !earlier.preserve && Self::retry_has_unintegrated_commits(&previous, unsettled) {
                return Ok(earlier.continued_for_unintegrated_commits());
            }
            if declared_commit.is_none()
                && declaration["status"] != "blocked"
                && !Self::retry_has_or_may_have_work(&previous)
            {
                continue;
            }
            if let Some(commit) = declared_commit {
                let Some(worktree) = parse_worktree(&previous) else {
                    break;
                };
                if commit == worktree.base_sha {
                    continue;
                }
                if earlier.carry
                    && crate::worktree::is_ancestor(
                        &worktree.repo_root,
                        commit,
                        &format!("refs/heads/{}", worktree.branch),
                    )
                    .unwrap_or(false)
                    && !crate::worktree::is_worktree_commit_integrated(&worktree, commit)
                {
                    earlier.reason = "delivery_commit_on_task_branch_after_empty_attempt";
                    return Ok(earlier);
                }
            } else if earlier.preserve {
                return Ok(earlier);
            }
            // Do not revive still older work past an attempt whose work is no longer continuable.
            break;
        }
        Ok(policy)
    }

    // A report-only round can carry unintegrated commits it never declared. If Git cannot
    // prove the commits are still available, leave the declaration's disposition unchanged.
    fn retry_has_unintegrated_commits(task: &ManagerTaskRecord, open_unsettled: bool) -> bool {
        open_unsettled
            && task.finalized_at.is_none()
            && task.public_state_token() == "completed"
            && parse_worktree(task).is_some_and(|worktree| {
                crate::worktree::task_checkout::unintegrated_attempt_commit(
                    &worktree,
                    &task.background_task_id,
                )
                .is_ok_and(|commit| commit.is_some())
            })
    }

    fn retry_has_or_may_have_work(task: &ManagerTaskRecord) -> bool {
        task.worktree_json.as_ref().is_some_and(|_| {
            parse_worktree(task).is_none_or(|worktree| {
                crate::worktree::retry_has_saved_work(&worktree, &task.background_task_id)
                    .unwrap_or(true)
            })
        })
    }

    fn standalone_retry_declaration(
        &self,
        task: &ManagerTaskRecord,
    ) -> Result<Value, ManagerOpError> {
        let result = self
            .ctx
            .store
            .get_result(&task.background_task_id)
            .map_err(ManagerOpError::store)?;
        let mut declaration = crate::delivery::work_surface_delivery_value(
            result
                .as_ref()
                .and_then(|result| result.result_text.as_deref()),
        );
        // A delivered worker that answers a follow-up question without committing
        // ends with a commitless report, but its earlier commits are still its
        // delivery. Judge the retry by the newest commit declaration, so it
        // continues from those commits instead of starting fresh without them.
        // A blocked report keeps its own rule.
        if declaration["commit_sha"].as_str().is_none_or(str::is_empty)
            && declaration["status"] != "blocked"
        {
            let declarations = self
                .ctx
                .store
                .list_task_result_declarations(&task.background_task_id)
                .map_err(ManagerOpError::store)?;
            if let Some(delivery) = declarations
                .iter()
                .rev()
                .map(|record| {
                    crate::delivery::work_surface_delivery_value(record.result_text.as_deref())
                })
                .find(|value| {
                    value["status"] == "completed"
                        && value["commit_sha"]
                            .as_str()
                            .is_some_and(|commit| !commit.is_empty())
                })
            {
                declaration = delivery;
            }
        }
        Ok(declaration)
    }

    pub fn load_retry_launches(
        &self,
        queue: &mut crate::task_lifecycle::retry_queue::Queue,
    ) -> Result<(), ManagerOpError> {
        if !queue.loaded {
            if let Some(raw) = self
                .ctx
                .store
                .load_module_config(crate::task_lifecycle::retry_queue::CONFIG_KEY)
                .map_err(ManagerOpError::store)?
            {
                queue.intents = serde_json::from_str(&raw)
                    .map_err(|e| ManagerOpError::store(format!("retry launch journal: {e}")))?;
            }
            queue.loaded = true;
        }
        Ok(())
    }

    pub fn save_retry_launches(
        &self,
        queue: &crate::task_lifecycle::retry_queue::Queue,
    ) -> Result<(), ManagerOpError> {
        self.ctx
            .store
            .save_module_config(
                crate::task_lifecycle::retry_queue::CONFIG_KEY,
                &serde_json::to_string(&queue.intents).map_err(ManagerOpError::store)?,
                now_ms(),
            )
            .map_err(ManagerOpError::store)
    }

    /// Refuse an explicit `base` on a retry that continues `previous` when that attempt has
    /// commits of its own past its dispatch base: continuing it checks out those commits, so
    /// the requested base would be silently ignored. An attempt without such commits answers
    /// Ok, and the retry starts fresh from the requested base instead.
    pub async fn refuse_base_over_delivery_commits(
        &self,
        previous: &ManagerTaskRecord,
        requested: &str,
    ) -> Result<(), ManagerOpError> {
        let Some(worktree) = parse_worktree(previous) else {
            return Ok(());
        };
        let previous_id = previous.background_task_id.clone();
        let requested = requested.to_string();
        let found = tokio::task::spawn_blocking(move || {
            crate::worktree::attempt_commit_past_dispatch_base(&worktree).map(|commit| commit.map(|commit| {
                let resolved = crate::worktree::repository_ref_sha(&worktree.repo_root, &requested).ok();
                let requested = match resolved {
                    Some(sha) if sha != requested => format!("{requested} ({sha})"),
                    _ => requested,
                };
                (commit, requested, worktree.base_sha)
            }))
        }).await.map_err(|error| ManagerOpError::store(error.to_string()))?
            .map_err(|error| ManagerOpError {
                code: RETRY_BASE_WITH_COMMITS,
                message: format!("{RETRY_BASE_WITH_COMMITS}: could not list the commits of previous attempt {previous_id}, so the requested base cannot be honoured safely: {error}"),
            })?;
        match found {
            None => Ok(()),
            Some((commit, requested, dispatch_base)) => Err(ManagerOpError {
                code: RETRY_BASE_WITH_COMMITS,
                message: format!("{RETRY_BASE_WITH_COMMITS}: base is ignored when continuing a delivery with commits; discard the item or omit base. Requested base {requested}; previous attempt {previous_id} has commit {commit} past its dispatch base {dispatch_base}."),
            }),
        }
    }

    pub fn resolve_launch_owner_provider(
        &self,
        requested: &str,
        _directory: &str,
        parent_task: Option<&ManagerTaskRecord>,
        _now: i64,
    ) -> Result<String, ManagerOpError> {
        if is_substrate_owner(requested).is_some() {
            return Ok(requested.to_string());
        }
        if let Some(parent) = parent_task {
            if let Some(owner) = parent
                .owner_provider_id
                .as_deref()
                .filter(|id| !id.is_empty())
            {
                if is_substrate_owner(owner).is_some() {
                    return Ok(owner.to_string());
                }
            }
        }
        Ok(requested.to_string())
    }

    /// Install both in-memory protections for a start before spawning/awaiting any async work:
    /// the project reservation (when applicable) and the recovery-visible start marker.
    pub fn claim_start_protections(&self, task_id: &str, slot: Option<ProjectSlot>) -> StartGuard {
        let mut starts = self
            .starts_in_flight
            .lock()
            .expect("starts_in_flight poisoned");
        self.install_start_protections(task_id, slot, &mut starts)
    }

    fn install_start_protections(
        &self,
        task_id: &str,
        slot: Option<ProjectSlot>,
        starts: &mut std::collections::HashSet<String>,
    ) -> StartGuard {
        let mut guards = self.slot_guards.lock().expect("slot_guards poisoned");
        if let Some(slot) = slot {
            guards.insert(task_id.to_string(), slot);
        }
        starts.insert(task_id.to_string());
        drop(guards);
        self.launch_started_at
            .lock()
            .expect("launch_started_at poisoned")
            .insert(task_id.to_string(), now_ms());
        StartGuard {
            set: Arc::clone(&self.starts_in_flight),
            task_id: task_id.to_string(),
            queued: None,
            worktree_include_reply: None,
        }
    }

    pub fn claim_queued_start(
        &self,
        task_id: &str,
        queued_task: &QueuedTask,
        slot: Option<ProjectSlot>,
        after_remove: impl FnOnce(),
    ) -> Option<StartGuard> {
        // Holding starts_in_flight across the queue-to-start handoff prevents recovery
        // from requeuing the pending row before its start marker and slot are installed.
        let mut starts = self
            .starts_in_flight
            .lock()
            .expect("starts_in_flight poisoned");
        let mut queued = self.queued.lock().expect("queued poisoned");
        if starts.contains(task_id) || queued.get(task_id) != Some(queued_task) {
            return None;
        }
        queued.remove(task_id);
        drop(queued);
        after_remove();
        let result = self.install_start_protections(task_id, slot, &mut starts);
        Some(result)
    }

    /// Bind a freshly-CREATED session to its task, handling a LOST `set_task_session` CAS with
    /// the three-case re-read so a just-created session never orphans a live runner:
    ///   - already bound to the SAME session → done (a concurrent path bound it; no orphan).
    ///   - still UNBOUND (newer row_version) → RETRY the bind with the fresh row_version (the
    ///     session is ours; the CAS only raced a metadata write).
    ///   - terminal, or bound to a DIFFERENT session → the new session is an ORPHAN: abort it
    ///     with a SESSION-SCOPED id (`abort-orphan-{task_id}-{session_id}`, so it can't collide
    ///     with the task's normal `abort-{task_id}` finalization effect), never leaking a runner.
    /// Returns a precise `BindOutcome` so the caller reports the TRUE task state (the old `bool`
    /// collapsed "bound by a concurrent path" with "still starting, deferred to recovery", and
    /// `start_task_body` then reported `running` for a task still `starting`):
    ///   - `BoundHere`: THIS call bound the session; caller proceeds to Running.
    ///   - `OwnedByConcurrentPath`: a concurrent path bound/aborted/terminalized it (same-session
    ///     bind, our session was an orphan we aborted, or the task row is gone).
    ///   - `DeferredStillStarting`: the bind could not be confirmed this pass (retry exhaustion
    ///     under contention, or an ambiguous store error); the task is STILL `starting`, left for
    ///     settled-create recovery.
    /// Bounded retry (a handful of attempts) since each loop re-reads a fresh row_version.
    pub async fn bind_created_session_or_abort_orphan(
        &self,
        task_id: &str,
        session_id: &str,
        provider_id: &str,
    ) -> BindOutcome {
        // Raised from 5 → 12: under heavy metadata-write contention (a competing progress_json /
        // bind keeps bumping row_version), 5 Lost CASs can exhaust BEFORE the row settles, and the
        // exhaustion path would then abort a still-VALID unbound session. More headroom + the
        // re-read-before-abort guard below make the false abort vanishingly unlikely.
        for _ in 0..12 {
            let cur = match self.ctx.store.get_task(task_id) {
                Ok(Some(t)) => t,
                // Task GENUINELY gone (Ok(None)): no row will ever bind this session → it is a
                // confirmed orphan → ABORT it (never leak a live runner), report owned-elsewhere.
                // If the abort intent did NOT persist (store error), DEFER so recovery redrives it
                // rather than claiming the leaked runner handled.
                Ok(None) => {
                    return if self
                        .abort_orphan_session(task_id, session_id, provider_id)
                        .await
                    {
                        BindOutcome::OwnedByConcurrentPath
                    } else {
                        BindOutcome::DeferredStillStarting
                    };
                }
                // A store READ error is AMBIGUOUS: the task may still be `starting` and legitimately
                // own this session. Do NOT abort (that would kill a live runner the task still owns,
                // then settled-create recovery would re-adopt the now-dead id). DEFER to recovery.
                Err(_) => return BindOutcome::DeferredStillStarting,
            };
            // CASE 1: already bound to the SAME session → a concurrent path won; we're done.
            if cur.session_id.as_deref() == Some(session_id) {
                return BindOutcome::OwnedByConcurrentPath;
            }
            // CASE 3a: bound to a DIFFERENT session, or terminal → our session is an orphan.
            let bound_other = cur.session_id.as_deref().is_some_and(|s| !s.is_empty());
            let is_terminal = cur
                .task_state
                .as_deref()
                .is_some_and(is_terminal_state_token);
            if bound_other || is_terminal {
                if !self
                    .abort_orphan_session(task_id, session_id, provider_id)
                    .await
                {
                    // The abort intent did NOT persist (store error). The orphan is DISOWNED
                    // (bound-other/terminal), so NO later finalization re-derives it: claiming it
                    // handled here would LEAK the live runner. RETRY on the next loop pass; a
                    // persistent store error makes the re-read at the top return Err →
                    // DeferredStillStarting (the reconcile/recovery loop redrives it later).
                    continue;
                }
                return BindOutcome::OwnedByConcurrentPath;
            }
            // CASE 2: still UNBOUND → try the bind at the fresh row_version.
            match self
                .ctx
                .store
                .set_task_session(task_id, session_id, cur.row_version, now_ms())
            {
                Ok(TaskCasOutcome::Applied { .. }) => {
                    self.working_set.remember(&cur);
                    self.working_set.update_session(task_id, Some(session_id));
                    self.working_set.update_provider(task_id, Some(provider_id));
                    return BindOutcome::BoundHere;
                }
                Ok(TaskCasOutcome::Lost) => continue, // raced a metadata write → re-read + retry
                // A store WRITE error has TWO causes that must be told apart, because manager_task.
                // session_id is UNIQUE:
                //   - PERMANENT: a UNIQUE violation; this session id is already bound to ANOTHER
                //     task. Retrying forever would strand THIS task `starting` holding its slot. Our
                //     session is then an ORPHAN colliding with a session another task owns → ABORT it
                //     (never leak the runner) and report owned-elsewhere.
                //   - TRANSIENT: a real I/O blip: the bind may or may not apply → DEFER to recovery.
                // Probe get_task_by_session to distinguish: a row owned by a DIFFERENT task proves
                // the UNIQUE conflict; None / our own task / a probe error is treated as transient.
                Err(_) => match self.ctx.store.get_task_by_session(session_id) {
                    Ok(Some(owner)) if owner.background_task_id != task_id => {
                        if self
                            .abort_orphan_session(task_id, session_id, provider_id)
                            .await
                        {
                            return BindOutcome::OwnedByConcurrentPath;
                        }
                        // Abort not durable → DEFER (recovery redrives the abort); do NOT loop
                        // (the bind would just re-hit the same UNIQUE violation).
                        return BindOutcome::DeferredStillStarting;
                    }
                    _ => return BindOutcome::DeferredStillStarting,
                },
            }
        }
        // RETRY EXHAUSTED (the row kept moving but never settled). RE-READ ONCE before aborting:
        // only abort if the session is truly DISOWNED (the row bound a different session, went
        // terminal, or vanished). If the row is STILL `starting`/unbound, this is OUR session:
        // a contention false-exhaustion, NOT an orphan, so do NOT abort it (that would kill a
        // valid runner and then re-adopt a dead session id). Leave it for the settled-create
        // recovery pass to bind on a quieter tick.
        match self.ctx.store.get_task(task_id) {
            Ok(Some(t)) => {
                let same = t.session_id.as_deref() == Some(session_id);
                let unbound_starting = t
                    .session_id
                    .as_deref()
                    .map(|s| s.is_empty())
                    .unwrap_or(true)
                    && t.task_state.as_deref() == Some("starting");
                if same {
                    // A concurrent path bound THIS session → it owns the task now.
                    return BindOutcome::OwnedByConcurrentPath;
                }
                if unbound_starting {
                    // Still ours to bind, just not settled this contended pass → DEFER to recovery.
                    return BindOutcome::DeferredStillStarting;
                }
                // Disowned (bound elsewhere / terminal) → abort the orphan. If the abort intent
                // did NOT persist (store error), do NOT claim it handled (that would LEAK the
                // disowned runner: nothing re-derives it) → DEFER so recovery redrives later.
                if self
                    .abort_orphan_session(task_id, session_id, provider_id)
                    .await
                {
                    BindOutcome::OwnedByConcurrentPath
                } else {
                    BindOutcome::DeferredStillStarting
                }
            }
            // CONFIRMED gone (Ok(None)): no row will ever bind this session → a true orphan → abort.
            Ok(None) => {
                if self
                    .abort_orphan_session(task_id, session_id, provider_id)
                    .await
                {
                    BindOutcome::OwnedByConcurrentPath
                } else {
                    // Abort intent did not persist → defer so recovery redrives the abort.
                    BindOutcome::DeferredStillStarting
                }
            }
            // STORE READ ERROR (Err): AMBIGUOUS: the row may still be `starting` and legitimately
            // own this live session. Do NOT abort (that would kill a runner we own and then re-adopt
            // a dead id). DEFER to settled-create recovery, which re-reads once the store is healthy.
            Err(_) => BindOutcome::DeferredStillStarting,
        }
    }

    /// Abort an ORPHANED just-created session (its task bound a different session or went
    /// terminal) with a session-scoped effect id, so a runner never leaks. Returns whether the
    /// abort intent is DURABLY recorded (Armed or already-present): `false` ONLY on a store
    /// record_intent error, so a caller that must not lose the abort (create-conflict settle) can
    /// hold off settling until every abort is durable. The eager host dispatch is best-effort
    /// (the reconciler redrives); durability is about the INTENT row, not the host call.
    async fn abort_orphan_session(
        &self,
        task_id: &str,
        session_id: &str,
        provider_id: &str,
    ) -> bool {
        let effect_id = format!("abort-orphan-{task_id}-{session_id}");
        let now = now_ms();
        let intent_epoch = 0;
        // ATOMIC ownership guard (TOCTOU close): record the abort ONLY IF no OTHER non-terminal
        // task owns this session, in the SAME store transaction as the check. A per-session re-read
        // in the caller still leaves a gap across this function's awaits where a concurrent
        // start_task_body could bind the session to a different task; doing the ownership check
        // INSIDE the record transaction means a just-bound live session is never aborted (the guard
        // returns OwnedElsewhere and we record nothing). The orphan-abort effect_id is session+task
        // scoped, so the dedup alone would not save a wrongly-targeted abort; this guard does.
        let guarded = self.ctx.store.record_orphan_abort_if_unowned(
            &prefrontal_core::effects::types::RecordIntentInput {
                effect_id,
                task_id: Some(task_id.to_string()),
                effect_type: "abort_session".to_string(),
                target_session: Some(session_id.to_string()),
                owner_provider: provider_id.to_string(),
                intent_epoch,
                transport: Some("in_process".to_string()),
                payload_json: json!({ "target_session_id": session_id }).to_string(),
                reconcile_deadline: Some(now + FINALIZE_RECONCILE_DEADLINE_MS),
            },
            session_id,
            task_id,
            now,
        );
        // OwnedElsewhere → another live task adopted the session; it is NOT an orphan. Report TRUE
        // (this task's disown is complete: there is nothing to abort), so callers treat the bind
        // as resolved and do not retry/leak. No abort dispatched.
        let recorded = match guarded {
            Ok(OrphanAbortGuard::OwnedElsewhere) => return true,
            Ok(OrphanAbortGuard::Recorded(o)) => Ok(o),
            Err(e) => Err(e),
        };
        // DURABILITY: a store error means the abort intent did NOT persist → report false so a
        // caller that cannot lose the abort holds off settling. AlreadySettled/InFlight mean a row
        // exists (idempotent re-record) → durable. Armed → durable + eager-dispatch below.
        let durable = matches!(
            &recorded,
            Ok(RecordOutcome::Armed(_))
                | Ok(RecordOutcome::AlreadySettled(_))
                | Ok(RecordOutcome::InFlight(_))
        );
        durable
    }

    /// Re-queue any durably-`pending`, no-session task that is ABSENT from the in-memory `queued`
    /// index. `promote_queued` removes a task from `queued` BEFORE spawning start_task; if that
    /// spawned future panics (an `.expect("...poisoned")`, the now_ms clock panic) before its
    /// requeue-on-error, the row stays durably `pending` in NO index → no cadence pass scans for it
    /// → it strands until restart (only rehydrate_on_boot re-seeds it). This reconciler closes that
    /// window: a pending row not currently queued (and not mid-start) is re-inserted so the next
    /// promote pass dispatches it. Idempotent (skips rows already in `queued` or starting in flight).
    #[cfg(any(test, feature = "test-support"))]
    pub fn reconcile_orphaned_pending(&self) -> usize {
        let tasks = match self.ctx.store.list_non_terminal_tasks() {
            Ok(tasks) => tasks,
            Err(_) => return 0,
        };
        self.reconcile_orphaned_pending_from(&tasks)
    }

    pub fn reconcile_orphaned_pending_from(
        &self,
        tasks: &[impl Borrow<ManagerTaskRecord>],
    ) -> usize {
        self.reconcile_orphaned_pending_with_observer(tasks, || {})
    }

    pub fn reconcile_orphaned_pending_with_observer(
        &self,
        tasks: &[impl Borrow<ManagerTaskRecord>],
        mut before_queue: impl FnMut(),
    ) -> usize {
        let mut requeued = 0;
        for t in tasks.iter().map(Borrow::borrow).filter(|t| {
            t.task_state.as_deref() == Some("pending")
                && t.session_id.as_deref().is_none_or(str::is_empty)
        }) {
            let task_id = &t.background_task_id;
            // Keep the start lock until the queue insert, matching promotion's atomic handoff.
            let starts = self
                .starts_in_flight
                .lock()
                .expect("starts_in_flight poisoned");
            if starts.contains(task_id) {
                continue;
            }
            // Belt-and-suspenders: also skip a task that already HOLDS a slot guard: it has been
            // promoted (a slot acquired for it) even if a transient read shows `pending`. Re-queuing
            // it would let a second promote acquire a SECOND slot and corrupt the per-model count.
            if self
                .slot_guards
                .lock()
                .expect("slot_guards poisoned")
                .contains_key(task_id)
            {
                continue;
            }
            before_queue();
            let mut queued = self.queued.lock().expect("queued poisoned");
            if queued.contains_key(task_id) {
                continue; // already indexed.
            }
            queued.insert(task_id.clone(), QueuedTask::from_record(t, i64::MAX));
            requeued += 1;
        }
        requeued
    }

    /// STORE-DRIVEN SPAWN PIN RECONCILER (slow cadence): release the in-memory persona spawn pins
    /// of sessions whose task is durably retired. The live release calls sit on the finalize,
    /// settle, discard, cancel and session-deleted paths; if one of those futures is dropped or
    /// panics before its release, the pins would otherwise stay for the life of the process. A
    /// session is retired only when every task bound to it is finalized, or is terminal with the
    /// same cancelled/session_deleted reasons the terminal path releases on. Completed and errored
    /// runs that are not finalized stay resumable on their session, so their pins are kept for a follow-up. A session no
    /// task row names (a head's own session, or a spawn not yet bound) is kept, and a read error
    /// skips the whole pass: a live session's pin is never dropped on unknown state.
    pub fn reconcile_retired_spawn_pins(&self) -> usize {
        let sessions = crate::persona::role::pin::store::spawn_pinned_session_ids();
        if sessions.is_empty() {
            return 0;
        }
        let Ok(tasks) = self.ctx.store.task_retirement_by_sessions(&sessions) else {
            return 0;
        };
        let mut retired: HashMap<String, bool> = HashMap::new();
        for task in tasks {
            let task_retired = task.finalized_at.is_some()
                || (task.recovery_state == "terminal"
                    && matches!(
                        task.terminal_reason.as_deref(),
                        Some("cancelled" | "session_deleted")
                    ));
            *retired.entry(task.session_id).or_insert(true) &= task_retired;
        }
        crate::persona::role::pin::store::sweep_ended_spawn_sessions(|session_id| {
            retired.get(session_id).copied().unwrap_or(false)
        })
    }

    pub fn claim_rerouted_queued_start(
        &self,
        task: &ManagerTaskRecord,
        previous: &QueuedTask,
        slot: Option<ProjectSlot>,
        model: &str,
        routing: &str,
    ) -> Option<StartGuard> {
        // Hold the same starts_in_flight and queued locks as claim_queued_start.
        // Updating model_json and removing the queue entry under those locks
        // prevents promote_queued or pending-task recovery from starting its prior model.
        let id = &task.background_task_id;
        let mut starts = self
            .starts_in_flight
            .lock()
            .expect("starts_in_flight poisoned");
        let mut queue = self.queued.lock().expect("queued poisoned");
        if starts.contains(id)
            || queue.get(id) != Some(previous)
            || !matches!(
                self.ctx
                    .store
                    .rebind_queued_task(id, model, routing, task.row_version, now_ms()),
                Ok(TaskCasOutcome::Applied { .. })
            )
        {
            return None;
        }
        queue.remove(id);
        drop(queue);
        Some(self.install_start_protections(id, slot, &mut starts))
    }

    pub fn reserve_launch_window(
        &self,
        windows: &Mutex<HashMap<String, Vec<i64>>>,
        key: &str,
        model: &str,
        now: i64,
    ) -> bool {
        let mut sends = windows.lock().expect("launch window poisoned");
        sends.retain(|_, times| {
            times.retain(|at| now.saturating_sub(*at) < FIRST_SEND_WINDOW_MS);
            !times.is_empty()
        });
        let times = sends.entry(model.to_string()).or_default();
        if times.len() >= FIRST_SENDS_PER_WINDOW {
            return false;
        }
        times.push(now);
        if self
            .ctx
            .store
            .save_module_config(
                key,
                &serde_json::to_string(&*sends).expect("launch window serializes"),
                now,
            )
            .is_err()
        {
            sends.get_mut(model).expect("reserved launch window").pop();
            return false;
        }
        true
    }

    /// Diagnostic seam: read the task state persisted by the scheduler.
    pub fn task_lifecycle_task_state_op(&self, params: Value) -> Result<Value, ManagerOpError> {
        let task_id = req_str(&params, "backgroundTaskId")?;
        let task = self
            .ctx
            .store
            .get_task(&task_id)
            .map_err(|e| ManagerOpError::store(e.to_string()))?;
        let Some(task) = task else {
            return Ok(json!({ "found": false }));
        };
        Ok(json!({
            "found": true,
            "taskState": task.task_state,
            "statusSnapshot": task.status_snapshot,
            "recoveryState": task.recovery_state,
            "terminalReason": task.terminal_reason,
            "sessionId": task.session_id,
        }))
    }

    pub fn defer_stranded_repair(&self, task: &ManagerTaskRecord, reason: &str) {
        let mut progress = task
            .progress_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .filter(Value::is_object)
            .unwrap_or_else(|| json!({}));
        progress["deferredDeliveryRepair"] = json!({
            "reason": reason, "observedAt": now_ms(),
            "runStartedAt": task.started_at.unwrap_or(task.time_created),
        });
        if let Err(error) = self.ctx.store.record_deferred_delivery_repair(
            &task.background_task_id,
            task.row_version,
            &progress.to_string(),
        ) {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] deferred repair persistence failed for {}: {error}",
                task.background_task_id
            );
        }
    }

    /// Acceptance carries the frozen documents regardless of Git integration policy. A run
    /// that ended early froze none: the only copies are in its checkout, which is deleted soon after.
    /// Owner-attested manual completion has no captured delivery to carry.
    /// `live_worktree` and `internal_doc_left_out` apply the settling head's
    /// decisions on top of the capture (see `internal_docs::apply_settle_choices`).
    pub fn prepare_accepted_delivery_internal_docs(
        &self,
        task_id: Option<&str>,
        work_item_id: &str,
        repo_path: &str,
        live_worktree: Option<&str>,
        internal_doc_left_out: &[String],
        explicit_without_capture: bool,
    ) -> Result<(Option<crate::internal_docs::PreparedDocs>, bool), ManagerOpError> {
        let Some(task_id) = task_id else {
            return Ok((None, false));
        };
        use prefrontal_core_store::delivery_snapshot::CaptureStatus;
        match self
            .ctx
            .store
            .delivery_capture_status(task_id)
            .map_err(ManagerOpError::store)?
        {
            Some(CaptureStatus::Pending) => {
                return Err(super::capture_wait::pending());
            }
            Some(CaptureStatus::Failed { .. }) if explicit_without_capture => {
                return Ok((None, true));
            }
            Some(CaptureStatus::Failed { reason }) => return Err(reports_not_saved(&reason)),
            _ => {}
        }
        let stored = self
            .ctx
            .store
            .delivery_snapshot_key_for_execution(task_id)
            .map_err(ManagerOpError::store)?
            .map(|(item, generation)| self.ctx.store.get_delivery_snapshot(&item, generation))
            .transpose()
            .map_err(ManagerOpError::store)?
            .flatten();
        let internal_docs_json = match (stored, live_worktree) {
            (Some(snapshot), _) => Some(snapshot.internal_docs_json),
            (None, Some(path)) if Path::new(path).is_dir() => {
                let primary = crate::worktree::primary_checkout(repo_path).ok();
                let captured = crate::internal_docs::capture(path, primary.as_deref())
                    .and_then(|docs| serde_json::to_string(&docs).map_err(|e| e.to_string()));
                match captured {
                    Ok(docs) => Some(docs),
                    Err(_) if explicit_without_capture => return Ok((None, true)),
                    Err(reason) => return Err(reports_not_saved(&reason)),
                }
            }
            _ => None,
        };
        internal_docs_json
            .map(|internal_docs_json| {
                let primary = crate::worktree::primary_checkout(repo_path)
                    .map_err(ManagerOpError::invalid)?;
                let task = self
                    .ctx
                    .store
                    .get_task(task_id)
                    .map_err(ManagerOpError::store)?
                    .ok_or_else(|| {
                        ManagerOpError::store(format!(
                            "task {task_id} disappeared during internal document carry"
                        ))
                    })?;
                let launch_hashes = crate::internal_docs::parse_launch_hashes(&task)
                    .map_err(ManagerOpError::store)?;
                let (captured, changed) = crate::internal_docs::apply_settle_choices(
                    &internal_docs_json,
                    live_worktree,
                    internal_doc_left_out,
                );
                let mut prepared = crate::internal_docs::PreparedDocs::prepare_with_launch_hashes(
                    &primary,
                    work_item_id,
                    std::slice::from_ref(&captured),
                    launch_hashes,
                )
                .map_err(|refusal| ManagerOpError {
                    code: refusal.code,
                    message: refusal.message(&primary),
                })?;
                prepared.set_changed_since_delivery(changed);
                prepared
                    .prepare_worktree_fallback(live_worktree, &captured)
                    .and_then(|()| {
                        prepared.rely_on_references(
                            &internal_docs_json,
                            live_worktree,
                            internal_doc_left_out,
                        )
                    })
                    .map_err(|refusal| ManagerOpError {
                        code: refusal.code,
                        message: refusal.message(&primary),
                    })?;
                Ok(prepared)
            })
            .transpose()
            .map(|docs| (docs, false))
    }

    pub fn prepare_discard_internal_docs(
        &self,
        task: &ManagerTaskRecord,
        worktree: &crate::worktree::TaskWorktree,
    ) -> crate::internal_docs::DisposalDocs {
        Self::prepare_discard_internal_docs_from_store(self.ctx.store.as_ref(), task, worktree)
    }

    pub fn prepare_discard_internal_docs_from_store(
        store: &prefrontal_core_store::AlfonsoCoreStore,
        task: &ManagerTaskRecord,
        worktree: &crate::worktree::TaskWorktree,
    ) -> crate::internal_docs::DisposalDocs {
        let task_id = &task.background_task_id;
        let item_id = store
            .work_item_for_execution(task_id)
            .ok()
            .flatten()
            .unwrap_or_else(|| task_id.clone());
        let mut snapshots = Vec::new();
        let mut skipped = Vec::new();
        let mut capture_warning = None;
        let primary = crate::worktree::primary_checkout(&worktree.repo_root);
        // Discard preserves the files about to be deleted, including reports written
        // after a delivery snapshot or by a worker that never declared a delivery.
        match crate::internal_docs::capture(&worktree.path, primary.as_deref().ok())
            .and_then(|docs| serde_json::to_string(&docs).map_err(|error| error.to_string()))
        {
            Ok(snapshot) => snapshots.push(snapshot),
            Err(reason) => {
                if !matches!(std::fs::symlink_metadata(&worktree.path), Err(error) if error.kind() == std::io::ErrorKind::NotFound)
                {
                    capture_warning = Some(reason);
                }
            }
        }
        // Frozen bytes may be the only readable copy left in an old checkout. Refused
        // entries are reported, not repaired by editing that checkout or vetoing disposal.
        match store
            .delivery_snapshot_key_for_execution(task_id)
            .and_then(|key| {
                key.map(|(item, generation)| store.get_delivery_snapshot(&item, generation))
                    .transpose()
            }) {
            Ok(Some(Some(snapshot))) => snapshots.push(snapshot.internal_docs_json),
            Ok(_) => {}
            Err(reason) => skipped.push(crate::internal_docs::SkippedDoc {
                path: ".cortexkit/".into(),
                size: 0,
                reason: reason.to_string(),
            }),
        }
        let launch_hashes =
            crate::internal_docs::parse_launch_hashes(task).unwrap_or_else(|reason| {
                skipped.push(crate::internal_docs::SkippedDoc {
                    path: ".cortexkit/".into(),
                    size: 0,
                    reason,
                });
                None
            });
        let mut docs = crate::internal_docs::DisposalDocs::carry(
            primary,
            &worktree.path,
            &item_id,
            &snapshots,
            skipped,
            launch_hashes,
        );
        docs.set_capture_warning(capture_warning);
        docs
    }

    pub fn record_execution_tip(
        &self,
        task: &ManagerTaskRecord,
        tip: &str,
    ) -> Result<(), ManagerOpError> {
        match self.ctx.store.record_execution_worktree_tip(
            &task.background_task_id, task.worktree_version,
            task.started_at.unwrap_or(task.time_created), tip, now_ms(),
        ).map_err(ManagerOpError::store)? {
            WorktreeCasOutcome::Applied { .. } => Ok(()),
            WorktreeCasOutcome::Lost { .. } => Err(ManagerOpError {
                code: "execution_tip_recording_conflict",
                message: "The execution changed while core was recording its branch tip, so settle stopped before choosing a delivery. Nothing was settled; send the same settle again.".into(),
            }),
        }
    }

    /// Locate the project directory for native-session routing. Check the liveness records
    /// for primary desktop sessions first, then agent residences and the host session registry.
    /// If no source knows the session, callers must not guess.
    pub fn resolve_enqueue_target_directory(&self, session_id: &str) -> Option<String> {
        if let Ok(candidates) = self.ctx.store.list_primary_session_evidence() {
            if let Some(candidate) = candidates.iter().find(|c| c.session_id == session_id) {
                return Some(candidate.directory.clone());
            }
        }
        self.ctx
            .store
            .peer_directory_for_session(session_id)
            .ok()
            .flatten()
    }

    /// A prompt to an execution whose worktree was never created has no worker to reach.
    /// Two states qualify: the launch failed while creating the worktree, or the launch is
    /// still queued and its planned path already holds files without `.git`, which makes
    /// creation refuse when the launch starts. Reporting this before the instruction is
    /// checked keeps the reply from naming the never-checked-out base commit as a missing ref.
    pub fn never_created_worktree_refusal(task: &ManagerTaskRecord) -> Option<Value> {
        let worktree = task
            .worktree_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<crate::worktree::TaskWorktree>(raw).ok())?;
        if !worktree.pending_create || task.started_at.is_some() {
            return None;
        }
        let state = task.task_state.as_deref().unwrap_or(&task.status_snapshot);
        let error = if task.terminal_reason.as_deref() == Some("worktree_create_failed") {
            task.last_error
                .clone()
                .unwrap_or_else(|| "worktree creation failed without a recorded error".into())
        } else {
            let path = std::path::Path::new(&worktree.path);
            // Only a queued launch: once it is starting, creation may be running right now.
            if state != "pending" || !path.is_dir() || path.join(".git").exists() {
                return None;
            }
            format!("planned worktree path already exists but is not a git worktree: {} (creation refuses this path when the launch starts)", worktree.path)
        };
        Some(prompt_err("worktree_never_created", &format!(
            "Execution {}: the worker's worktree was never created: {error}; nothing to steer, relaunch.", task.background_task_id,
        )))
    }

    pub fn never_started_steer_refusal(
        &self,
        task: &ManagerTaskRecord,
        params: &Value,
    ) -> Result<Option<Value>, ManagerOpError> {
        if params["steerOnly"] != true || !execution_never_started(task) {
            return Ok(None);
        }
        let item = self
            .ctx
            .store
            .work_item_for_execution(&task.background_task_id)
            .map_err(|error| ManagerOpError::store(error.to_string()))?;
        let retry = item
            .map(|id| format!("work run id={id}"))
            .unwrap_or_else(|| "work run with the original brief".into());
        Ok(Some(prompt_err(
            "execution_never_started",
            &format!(
                "Execution {} never started; no steer was delivered. {retry} retries it.",
                task.background_task_id,
            ),
        )))
    }

    pub fn refresh_accepted_prompt_parent(
        &self,
        task_id: &str,
        context: &prefrontal_core::manager::store::ParentContextUpdate,
        reply: &Value,
    ) {
        // A refusal must not redirect future wakes to a caller whose instruction
        // was rejected. Keep the existing best-effort write for accepted routes.
        if reply["ok"] == true {
            let _ = self
                .ctx
                .store
                .set_parent_context(task_id, context, now_ms());
            let _ = self.ctx.store.clear_follow_up_failure(task_id);
        }
    }

    /// Persist a retained-session revival before returning a slot-wait receipt. The
    /// normal launch FIFO owns scheduling; this record supplies its durable payload.
    pub fn queue_slot_prompt(
        &self,
        task: &ManagerTaskRecord,
        text: &str,
        key: Option<&str>,
    ) -> Result<Value, ManagerOpError> {
        let id = &task.background_task_id;
        let prompt = SlotPrompt {
            text: text.to_string(),
            effect_id: key
                .map(str::to_string)
                .unwrap_or_else(|| format!("slot-prompt-{id}-{}", now_ms())),
            queued_at: now_ms(),
            run_started_at: task.started_at,
            refused_sends: vec![],
            refusal_notified: false,
        };
        for _ in 0..8 {
            let current = self
                .ctx
                .store
                .get_task(id)
                .map_err(|error| ManagerOpError::store(error.to_string()))?
                .ok_or_else(|| {
                    ManagerOpError::store(format!("Task disappeared while queuing prompt: {id}"))
                })?;
            if !slot_prompt_eligible(&current) || current.started_at != prompt.run_started_at {
                return Ok(prompt_err(
                    "invalid_state",
                    "The execution changed before its prompt could be queued",
                ));
            }
            if slot_prompt(&current).is_some() {
                return Ok(self.slot_prompt_queue_reply(&current));
            }
            let progress = write_progress_key(
                current.progress_json.as_deref(),
                "slot_prompt",
                Some(serde_json::to_value(&prompt).map_err(ManagerOpError::store)?),
            );
            match self
                .ctx
                .store
                .update_task_state(
                    id,
                    &TaskStateUpdate {
                        progress_json: Some(progress),
                        ..Default::default()
                    },
                    current.row_version,
                    now_ms(),
                )
                .map_err(|error| ManagerOpError::store(error.to_string()))?
            {
                TaskCasOutcome::Applied { .. } => {
                    let mut queued_task = current.clone();
                    queued_task.progress_json = Some(write_progress_key(
                        current.progress_json.as_deref(),
                        "slot_prompt",
                        Some(serde_json::to_value(&prompt).map_err(ManagerOpError::store)?),
                    ));
                    self.queued.lock().expect("queued poisoned").insert(
                        id.clone(),
                        QueuedTask::from_record(&queued_task, prompt.queued_at),
                    );
                    return Ok(self.slot_prompt_queue_reply(&queued_task));
                }
                TaskCasOutcome::Lost => continue,
            }
        }
        Err(ManagerOpError::store(format!(
            "Could not persist slot prompt for {id} after contention"
        )))
    }

    pub fn slot_prompt_queue_reply(&self, task: &ManagerTaskRecord) -> Value {
        let queued = QueuedTask::from_record(task, now_ms());
        let id = &task.background_task_id;
        let position = 1 + self
            .queued
            .lock()
            .expect("queued poisoned")
            .iter()
            .filter(|(other, entry)| {
                other.as_str() != id
                    && queued.project.is_some()
                    && entry.project == queued.project
                    && (entry.queued_at, other.as_str()) < (queued.queued_at, id.as_str())
            })
            .count();
        json!({"ok":true,"action":"queued","state":"queued","delivery":"queued_slot",
            "sessionId":task.session_id,"model":queued.model_key,"position":position,
            "note":format!("Waiting for a free worker slot in this project: number {position} in line. It starts by itself.")})
    }

    pub fn remember_refused_slot_prompt(&self, task_id: &str) {
        if let Ok(Some(task)) = self.ctx.store.get_task(task_id) {
            if let Some(prompt) =
                slot_prompt(&task).filter(|prompt| !prompt.refused_sends.is_empty())
            {
                self.queued.lock().expect("queued poisoned").insert(
                    task_id.into(),
                    QueuedTask::from_record(&task, prompt.queued_at),
                );
            }
        }
    }

    pub fn worker_session_has_refused_send(&self, session: &str) -> bool {
        self.worker_session_refused_send_due(session).is_some()
    }

    /// The stall ladder checks refused sends and runner outages together. They
    /// use the same task row, so only validate and load that row once.
    pub(crate) fn worker_session_delivery_blocked(&self, session: &str) -> bool {
        match self.worker_reads.by_session(&self.ctx.store, session) {
            Ok(Some(reading)) => {
                self.worker_refused_send_due(&reading.task, &reading.state)
                    .is_some()
                    || Self::runner_outage(
                        reading.substrate.as_deref(),
                        reading.task_state.as_deref(),
                        reading.session_id.as_deref(),
                        reading.progress_json.as_deref(),
                    )
            }
            Ok(None) => false,
            // A full row can fail to hydrate even when its progress is readable.
            Err(_) => self.runner_outage_for_session(session),
        }
    }

    /// `Some` when the session's worker waits on a refused send or an account wait,
    /// holding the earliest retry time the wait names.
    pub fn worker_session_refused_send_due(&self, session: &str) -> Option<Option<i64>> {
        let reading = self
            .worker_reads
            .by_session(&self.ctx.store, session)
            .ok()
            .flatten()?;
        self.worker_refused_send_due(&reading.task, &reading.state)
    }

    pub(super) fn worker_refused_send_due(
        &self,
        task: &ManagerTaskRecord,
        state: &LlmRunnerRunState,
    ) -> Option<Option<i64>> {
        if let Some(prompt) = slot_prompt(task).filter(|prompt| !prompt.refused_sends.is_empty()) {
            return Some(prompt.refused_sends.iter().map(|send| send.retry_at).min());
        }
        crate::routing_wait::mason_task_wait_for(&self.ctx.store, task, state)
            .map(|(_, _, retry_at)| Some(retry_at))
    }

    /// Store a startup or slot-wait steer with a task-row CAS. `None` means startup finished before the
    /// write landed, so the caller must route against the newly observed task state.
    pub fn queue_startup_steer(
        &self,
        task_id: &str,
        effect_id: &str,
        text: &str,
        now: i64,
    ) -> Result<Option<Value>, ManagerOpError> {
        self.queue_steer(task_id, effect_id, text, None, now)
    }

    pub(super) fn queue_steer(
        &self,
        task_id: &str,
        effect_id: &str,
        text: &str,
        running: Option<(&str, &Value)>,
        now: i64,
    ) -> Result<Option<Value>, ManagerOpError> {
        for _ in 0..8 {
            let task = self
                .ctx
                .store
                .get_task(task_id)
                .map_err(|error| ManagerOpError::store(error.to_string()))?
                .ok_or_else(|| {
                    ManagerOpError::store(format!(
                        "Task not found while queuing startup steer: {task_id}"
                    ))
                })?;
            let eligible = if let Some((session, _)) = running {
                task.task_state.as_deref() == Some("running")
                    && task.session_id.as_deref() == Some(session)
            } else {
                task.task_state.as_deref() == Some("starting") || slot_prompt(&task).is_some()
            };
            if !eligible {
                return Ok(None);
            }
            let mut root = task
                .progress_json
                .as_deref()
                .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                .and_then(|value| value.as_object().cloned())
                .unwrap_or_default();
            let mut steers = root
                .get(STARTUP_STEERS_KEY)
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            if let Some(existing) = steers
                .iter()
                .find(|entry| entry["effectId"].as_str() == Some(effect_id))
            {
                return Ok(Some(existing.clone()));
            }
            let mut record =
                json!({"effectId":effect_id,"text":text,"state":"queued","queuedAt":now});
            if let Some((session, payload)) = running {
                record["boundSession"] = json!(session);
                record["payload"] = payload.clone();
            }
            steers.push(record.clone());
            root.insert(STARTUP_STEERS_KEY.to_string(), Value::Array(steers));
            let progress = Value::Object(root).to_string();
            match self.ctx.store.update_task_state(
                task_id,
                &TaskStateUpdate {
                    progress_json: Some(progress),
                    // The head reads that the message is queued. If the worker's model
                    // changes before it goes out, the next worker gets it from its text.
                    queued_prompt: Some(effect_id.into()),
                    ..Default::default()
                },
                task.row_version,
                now,
            ) {
                Ok(TaskCasOutcome::Applied { .. }) => return Ok(Some(record)),
                Ok(TaskCasOutcome::Lost) => continue,
                Err(error) => return Err(ManagerOpError::store(error.to_string())),
            }
        }
        Err(ManagerOpError::store(format!(
            "Could not persist startup steer for {task_id} after contention"
        )))
    }

    /// Record the outcome of one queued steer without overwriting concurrent task progress.
    pub fn update_startup_steer(
        &self,
        task_id: &str,
        effect_id: &str,
        state: &str,
        reason: Option<&str>,
        run_id: Option<&str>,
    ) -> Result<(), ManagerOpError> {
        for _ in 0..8 {
            let task = self
                .ctx
                .store
                .get_task(task_id)
                .map_err(|error| ManagerOpError::store(error.to_string()))?
                .ok_or_else(|| {
                    ManagerOpError::store(format!(
                        "Task not found while updating startup steer: {task_id}"
                    ))
                })?;
            let mut root = task
                .progress_json
                .as_deref()
                .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                .and_then(|value| value.as_object().cloned())
                .unwrap_or_default();
            let Some(steers) = root
                .get_mut(STARTUP_STEERS_KEY)
                .and_then(Value::as_array_mut)
            else {
                return Ok(());
            };
            let Some(record) = steers
                .iter_mut()
                .find(|entry| entry["effectId"].as_str() == Some(effect_id))
            else {
                return Ok(());
            };
            record["state"] = json!(state);
            if let Some(reason) = reason {
                record["reason"] = json!(reason);
            }
            if let Some(run_id) = run_id {
                record["runId"] = json!(run_id);
            }
            let progress = Value::Object(root).to_string();
            match self.ctx.store.update_task_state(
                task_id,
                &TaskStateUpdate {
                    progress_json: Some(progress),
                    ..Default::default()
                },
                task.row_version,
                now_ms(),
            ) {
                Ok(TaskCasOutcome::Applied { .. }) => return Ok(()),
                Ok(TaskCasOutcome::Lost) => continue,
                Err(error) => return Err(ManagerOpError::store(error.to_string())),
            }
        }
        Err(ManagerOpError::store(format!(
            "Could not update startup steer for {task_id} after contention"
        )))
    }

    /// Test-only delay registry keyed by task so unrelated prompt tests can run without interference.
    #[cfg(any(test, feature = "test-support"))]
    fn prompt_preflight_read_delays_for_test(
    ) -> &'static Mutex<HashMap<String, (Duration, Duration)>> {
        static DELAYS: std::sync::OnceLock<Mutex<HashMap<String, (Duration, Duration)>>> =
            std::sync::OnceLock::new();
        DELAYS.get_or_init(|| Mutex::new(HashMap::new()))
    }

    /// Install per-read delays without coupling fault injection to a production task or session id.
    #[cfg(any(test, feature = "test-support"))]
    pub fn set_prompt_preflight_read_delays_for_test(
        task_id: &str,
        status_delay: Duration,
        baseline_delay: Duration,
    ) {
        Self::prompt_preflight_read_delays_for_test()
            .lock()
            .expect("prompt preflight delays poisoned")
            .insert(task_id.to_string(), (status_delay, baseline_delay));
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn take_prompt_preflight_read_delay_for_test(
        task_id: &str,
        baseline_read: bool,
    ) -> Duration {
        let mut delays = Self::prompt_preflight_read_delays_for_test()
            .lock()
            .expect("prompt preflight delays poisoned");
        let Some(mut pair) = delays.remove(task_id) else {
            return Duration::ZERO;
        };
        let delay = if baseline_read { pair.1 } else { pair.0 };
        if baseline_read {
            pair.1 = Duration::ZERO;
        } else {
            pair.0 = Duration::ZERO;
        }
        if pair.0 != Duration::ZERO || pair.1 != Duration::ZERO {
            delays.insert(task_id.to_string(), pair);
        }
        delay
    }

    #[cfg(any(test, feature = "test-support"))]
    fn prompt_preflight_baseline_read_gates_for_test() -> &'static Mutex<
        HashMap<
            String,
            (
                tokio::sync::oneshot::Sender<()>,
                tokio::sync::oneshot::Receiver<()>,
            ),
        >,
    > {
        static GATES: std::sync::OnceLock<
            Mutex<
                HashMap<
                    String,
                    (
                        tokio::sync::oneshot::Sender<()>,
                        tokio::sync::oneshot::Receiver<()>,
                    ),
                >,
            >,
        > = std::sync::OnceLock::new();
        GATES.get_or_init(|| Mutex::new(HashMap::new()))
    }

    /// Pause before the follow-up reads its current transcript baseline, so a test can verify that the worktree-operation guard remains held.
    #[cfg(any(test, feature = "test-support"))]
    pub fn install_prompt_preflight_baseline_read_gate_for_test(
        task_id: &str,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Sender<()>,
    ) {
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let previous = Self::prompt_preflight_baseline_read_gates_for_test()
            .lock()
            .expect("prompt preflight read gates poisoned")
            .insert(task_id.to_string(), (entered_tx, release_rx));
        assert!(
            previous.is_none(),
            "a baseline-read gate is already installed for {task_id}"
        );
        (entered_rx, release_tx)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub async fn wait_for_prompt_preflight_baseline_read_gate_for_test(&self, task_id: &str) {
        let gate = Self::prompt_preflight_baseline_read_gates_for_test()
            .lock()
            .expect("prompt preflight read gates poisoned")
            .remove(task_id);
        if let Some((entered_tx, release_rx)) = gate {
            let _ = entered_tx.send(());
            let _ = release_rx.await;
        }
    }

    pub fn record_detached_follow_up_failure(
        &self,
        task: &ManagerTaskRecord,
        caller: Option<&str>,
        attempt: &str,
        reason: &str,
        retry_call: &str,
    ) {
        let task_id = &task.background_task_id;
        let notice = prefrontal_core_store::inbox::CoreNotice {
            family: "follow_up_preflight_failure",
            idempotency_key: attempt.to_string(),
            text: format!("Follow-up prompt for {task_id} was not delivered: {reason}\nRetry exactly: {retry_call}"),
            read_more: format!("work(action=\"show\", id={task_id:?})"),
            source: json!({"task_id":task_id,"attempt":attempt}),
            template: None,
            slots: Default::default(),
            replace_key: None,
            attention: cortexkit_role_agent_inbox::post::Attention::Wake,
        };
        if let Err(error) = self.ctx.store.record_follow_up_failure(
            task_id,
            &json!({"attempt":attempt,"reason":reason,"retry_call":retry_call}),
            caller.map(|session| (session, &notice)),
            now_ms(),
        ) {
            eprintln!("[{PREFRONTAL_MODULE_ID}] could not record detached follow-up failure for {task_id}: {error}");
        }
    }

    /// A revival claim (`claim_resume` / `claim_follow_up`) turns a task that
    /// memory had dropped as terminal back into a running row. Tell the
    /// in-memory working set, as a launch does after `record_task`, so the
    /// next reconcile does not find the task only in the store. The row is
    /// re-read because the claim returns just the new row version. A failed
    /// read is left to the next reconcile, which repairs memory from the store.
    ///
    /// The claim also stores the message, so the worker gets whatever it says about a checkout
    /// that was made again.
    pub fn remember_claimed_revival(&self, task_id: &str) {
        self.launch_files_told(task_id);
        if let Ok(Some(task)) = self.ctx.store.get_task(task_id) {
            self.working_set.remember(&task);
        }
    }

    pub fn matching_revival_prompt(
        &self,
        task_id: &str,
        effect_id: &str,
    ) -> Option<(ManagerTaskRecord, EffectIntent)> {
        let task = self.ctx.store.get_task(task_id).ok().flatten()?;
        let intent = self.ctx.store.get_intent(effect_id).ok().flatten()?;
        if intent.task_id.as_deref() != Some(task_id)
            || intent.target_session != task.session_id
            || Some(intent.created_at) != task.started_at
        {
            return None;
        }
        Some((task, intent))
    }

    pub fn quota_model_move_pending(&self, previous: &str) -> bool {
        self.ctx
            .store
            .latest_spend_model_move(previous, false)
            .ok()
            .flatten()
            .is_some()
            || self
                .ctx
                .store
                .get_intent(&format!("quota-model-move-{previous}"))
                .ok()
                .flatten()
                .is_some_and(|intent| {
                    matches!(
                        intent.status,
                        EffectStatus::SentPending | EffectStatus::OutcomeUnknown
                    )
                })
    }

    /// Tell routing that the provider refused the credential this run was frozen on
    /// for lack of entitlement or of enough balance (see
    /// `llm_runner_consumer::credential_refusal`), so
    /// routing stops choosing the provider through that credential before this work
    /// is retried.
    /// The report goes with the decision's outcome through the shared provider-outcome
    /// reporter and is awaited here, ahead of terminalization, so a retry's selection
    /// cannot run before routing has the fence. Routing keeps the first outcome a
    /// decision gets, so the terminal report that follows changes nothing.
    pub async fn report_credential_refusal(
        &self,
        task: &ManagerTaskRecord,
        snapshot: &crate::llm_runner_consumer::LlmRunnerStatusSnapshot,
        error: &Value,
    ) {
        use crate::llm_runner_consumer::credential_refusal::{
            credential_refusal_kind, credential_refusal_outcome, CredentialRefusalKind,
            ENTITLEMENT_ERROR,
        };
        // An empty balance Broca names the credential for is reported by
        // `handle_broca_quota_exhaustion_inner` instead, which reports the decision as
        // interrupted so the one exhausted credential does not count against the model.
        // No other path reports an entitlement refusal or a too-small balance.
        if !matches!(
            credential_refusal_kind(error),
            Some(CredentialRefusalKind::Entitlement | CredentialRefusalKind::CreditInsufficient)
        ) {
            return;
        }
        let state = parse_llm_runner_run_state(task);
        if crate::llm_runner_consumer::run_reports_admissions(
            &state,
            snapshot.run_id.as_deref().or(state.status_run_id()),
        ) {
            return;
        }
        let Some(decision_id) = route_decision_id_for_task(task) else {
            return;
        };
        let provider_id = task_model_provider(task).unwrap_or_default();
        let Some(provider) =
            credential_refusal_outcome(error, snapshot.auth_selection.as_deref(), &provider_id)
        else {
            return;
        };
        let credential = provider.credential_id.clone().unwrap_or_default();
        let code = provider
            .credential_refusal
            .as_ref()
            .map_or(ENTITLEMENT_ERROR, |refusal| refusal.code.as_str());
        let last_error = Some(format!(
            "{code}: provider {provider_id} refused credential {credential}"
        ));
        // The error outcome the run's terminal report would have given it.
        let outcome = RouteOutcome::Error;
        let local_run = snapshot
            .run_id
            .as_deref()
            .unwrap_or(task.background_task_id.as_str());
        let recorder =
            crate::routing_cooldown::task_recorder(&self.ctx.route_cooldown_recorder, task);
        if let Err(error) = match crate::routing_report::enqueue_outcome(
            &self.ctx.store,
            &decision_id,
            local_run,
            &task.background_task_id,
            outcome,
            Some(&provider),
            None,
            now_ms(),
            snapshot.run_id.is_some(),
        ) {
            Ok(true) => {
                recorder
                    .set_decision_outcome_with_provider(
                        &decision_id,
                        RouteOutcome::Interrupted,
                        last_error,
                        provider,
                    )
                    .await
            }
            Ok(false) => {
                recorder
                    .set_decision_outcome_with_provider(&decision_id, outcome, last_error, provider)
                    .await
            }
            Err(error) => Err(error),
        } {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: credential refusal for {} (decision {decision_id}) did not reach routing: {error}",
                task.background_task_id
            );
        }
    }

    pub fn reserve_project_for_revival(&self, task: &ManagerTaskRecord) -> bool {
        self.reserve_revival_slot(
            &task.background_task_id,
            &QueuedTask::from_record(task, now_ms()),
        )
    }

    pub(super) fn reserve_revival_slot(&self, id: &str, queued: &QueuedTask) -> bool {
        let mut guards = self.slot_guards.lock().expect("slot_guards poisoned");
        if guards.contains_key(id) {
            return true;
        }
        match self.try_task_slot(id, queued) {
            Ok(Some(slot)) => {
                guards.insert(id.to_owned(), slot);
                true
            }
            Ok(None) => true,
            Err(()) => false,
        }
    }

    /// Build the prompt_session intent spec for a resume/follow-up, stamped with the provider's
    /// current epoch (so the post-commit eager dispatch settles cleanly). The effect_id is
    /// deterministic per (task, kind) so a redrive after a crash is idempotent.
    pub async fn worker_prompt_intent_spec(
        &self,
        task: &ManagerTaskRecord,
        session_id: &str,
        provider_id: &str,
        text: &str,
        kind: &str,
        idempotency_key: Option<&str>,
        input: Option<prefrontal_core::manager::provider_policy::SendInput>,
    ) -> Result<FinalizationIntentSpec, crate::worker_prompt::WorkerPromptError> {
        #[cfg(any(test, feature = "test-support"))]
        if crate::test_mode::active() {
            assert!(
                !self.ctx.store.writer_is_held_for_test(),
                "prompt rendering ran inside the store writer"
            );
        }
        let intent_epoch = 0;
        let mut payload = build_worker_prompt_payload(task, session_id, text)?;
        if let Some(input) = input {
            crate::llm_runner_consumer::mark_send_input_from(
                &self.ctx.store,
                task,
                &mut payload,
                input,
            );
        }
        Ok(FinalizationIntentSpec {
            effect_id: idempotency_key
                .map(str::to_string)
                .unwrap_or_else(|| format!("{kind}-{}-{}", task.background_task_id, now_ms())),
            effect_type: "prompt_session".to_string(),
            target_session: Some(session_id.to_string()),
            owner_provider: provider_id.to_string(),
            intent_epoch,
            transport: Some("in_process".to_string()),
            payload_json: payload.to_string(),
            next_reconcile_at: now_ms() + FINALIZE_DISPATCH_GRACE_MS,
            reconcile_deadline: Some(now_ms() + INITIAL_PROMPT_RECONCILE_DEADLINE_MS),
        })
    }

    /// Record the finalize/discard evaluation row (the routing-feedback signal).
    pub fn record_finalize_eval(
        &self,
        task: &ManagerTaskRecord,
        params: &Value,
        outcome: &str,
        now: i64,
    ) {
        let eval = Self::finalize_eval_input(task, params, outcome, now);
        self.record_task_evaluation(&eval);
    }

    pub(super) fn record_task_evaluation(
        &self,
        eval: &prefrontal_core::manager::task_record::RecordTaskEvaluationInput,
    ) {
        if let Err(e) = ManagerTaskStore::record_evaluation(self.ctx.store.as_ref(), eval) {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: record_evaluation failed for {}: {e}",
                eval.background_task_id
            );
        }
    }

    pub fn finalize_eval_input(
        task: &ManagerTaskRecord,
        params: &Value,
        outcome: &str,
        now: i64,
    ) -> prefrontal_core::manager::task_record::RecordTaskEvaluationInput {
        prefrontal_core::manager::task_record::RecordTaskEvaluationInput {
            scorer_agent_id: None,
            background_task_id: task.background_task_id.clone(),
            outcome: outcome.to_string(),
            agent: task.agent.clone(),
            model_json: task.model_json.clone(),
            requirement_json: None,
            signals_json: None,
            work_quality: parse_work_quality_param(params).ok().flatten(),
            correctness: None,
            code_quality: None,
            notes: opt_str(params, "notes"),
            evaluator_session_id: opt_str(params, "evaluatorSessionId"),
            created_at: now,
        }
    }

    /// End a Broca mason's launch because its first send has no usable fetch plan, naming
    /// why. A mason never falls back to a send without its plan. The reason is recorded as
    /// the first send's refusal in the run state (where the status poll reads refusals) and
    /// travels in the returned outcome into the task's terminal error, so the launching
    /// head's failure notice and `work show` both carry it.
    pub fn fail_broca_mason_plan(&self, task_id: &str, reason: String) -> InitialPromptOutcome {
        let bytes = self
            .ctx
            .store
            .get_task(task_id)
            .ok()
            .flatten()
            .and_then(|task| task.initial_prompt_json)
            .map_or(0, |body| body.len());
        crate::llm_runner_consumer::call_failure_log::initial_prompt_failure(
            &self.ctx.store,
            task_id,
            reason.split(':').next().unwrap_or("plan_unavailable"),
            true,
            bytes,
            &reason,
        );
        self.record_initial_send_refusal(task_id, &reason);
        InitialPromptOutcome::PlanFailure(reason)
    }

    /// Name why a worker's first send failed in its run state, where the status poll reads
    /// refusals from.
    fn record_initial_send_refusal(&self, task_id: &str, reason: &str) {
        let Ok(Some(task)) = self.ctx.store.get_task(task_id) else {
            return;
        };
        let mut state = parse_llm_runner_run_state(&task);
        state.last_send_refusal = Some(crate::llm_runner_consumer::SendRefusal {
            send_id: format!("initial-prompt-{task_id}"),
            reason: reason.to_string(),
            at: now_ms(),
        });
        if let Ok(json) = serde_json::to_string(&state) {
            let _ = self
                .ctx
                .store
                .set_task_substrate_run_json(task_id, Some(&json), now_ms());
        }
    }

    /// Ask the repository tool provider to approve explicit paths under the head's scope before creating the worker.
    pub async fn preflight_launch_allow_paths(
        &self,
        cwd: &std::path::Path,
        head_session: &str,
        allow_paths: &Value,
    ) -> Result<(), MasonPlanUnavailable> {
        use crate::fetch_plan::{plan::SessionKind, preflight::PreflightPort, production};

        let kind = SessionKind::Worker;
        let (scope, params) = production::worker_preflight_context(allow_paths, kind.aft_params(), || {
            crate::flow_relay::FlowScopeDirectory::resolve_head_scope(self.ctx.store.as_ref(), head_session)
        }).map_err(|error| MasonPlanUnavailable::HeadScopeUnavailable {
            cause: format!("allow_paths needs the launching head's scope, which couldn't be resolved: {error:?}"),
        })?;
        let Some(scope) = scope else {
            return Ok(());
        };
        #[cfg(any(test, feature = "test-support"))]
        if let Some(worker) = self.broca_worker_test.lock().unwrap().as_mut() {
            worker.allow_paths.push(allow_paths.clone());
            return worker
                .compositions
                .pop_front()
                .expect("allow_paths preflight script exhausted")
                .map(|_| ());
        }
        let port =
            production::SubcPreflightPort::new(&self.ctx.connection_file).with_head_scope(scope);
        production::retry_preflight_until(production::launch_preflight_deadline(), || async {
            let reply = port
                .catalog(
                    "aft",
                    cwd,
                    json!({"preset":kind.aft_preset(), "params":params}),
                )
                .await
                .map_err(production::ComposeError::Preflight)?;
            crate::fetch_plan::preflight::manifest_from_answer("aft", &reply)
                .map_err(production::ComposeError::Preflight)?;
            Ok(())
        })
        .await
        .map_err(MasonPlanUnavailable::from)
    }

    pub async fn runner_composition_scope(
        &self,
        cwd: &std::path::Path,
        head_session_id: &str,
        scope_task: Option<&ManagerTaskRecord>,
    ) -> Result<crate::flow_relay::HeadScope, MasonPlanUnavailable> {
        match scope_task {
            Some(task) => worker_preflight_scope(&self.ctx.store, task, cwd).await,
            None => crate::flow_relay::FlowScopeDirectory::resolve_head_scope(
                self.ctx.store.as_ref(),
                head_session_id,
            )
            .map_err(|error| MasonPlanUnavailable::HeadScopeUnavailable {
                cause: format!("worker_preflight_requires_head_scope: {error:?}"),
            }),
        }
    }

    /// The capability requirements `role`'s persona declares, read from the persona catalog
    /// for `directory`. A role with no catalog entry requires nothing.
    pub fn persona_requirements(
        directory: &std::path::Path,
        role: &str,
    ) -> Vec<crate::persona::manifest::PersonaRequirement> {
        let inputs = crate::persona::catalog::CatalogRootInputs::from_environment(Some(directory));
        match crate::persona::catalog::loader::load_catalog_role(&inputs, role, None) {
            Ok(Some(bundle)) => bundle.manifest.requires,
            _ => Vec::new(),
        }
    }

    /// The persona tool names a role is rendered with: the session's tool names that are in
    /// the persona tool vocabulary, plus `ask`. Only vocabulary names are passed: the role
    /// check reads every known tool name that appears quoted in the role text as a tool
    /// reference, and AFT's `status` tool would turn the `"status"` key of the mason's
    /// result contract into an unguarded reference and refuse the role. Leaving a name out
    /// of the role context does not undeclare it: the send still carries every tool.
    pub fn role_persona_tools<'a>(session_tools: &[&'a str]) -> Vec<&'a str> {
        let mut persona_tools: Vec<&str> = session_tools
            .iter()
            .copied()
            .filter(|name| crate::persona::tool_names::is_frozen_tool(name))
            .collect();
        // A planned session's composition already names core's `ask`.
        if !persona_tools.contains(&"ask") {
            persona_tools.push("ask");
        }
        persona_tools
    }

    pub async fn finalization_intent(
        &self,
        effect_id: String,
        effect_type: &str,
        target_session: &str,
        provider_id: &str,
        transport: &str,
        payload_json: String,
    ) -> Result<FinalizationIntentSpec, ManagerOpError> {
        let intent_epoch = 0;
        let now = now_ms();
        Ok(FinalizationIntentSpec {
            effect_id,
            effect_type: effect_type.to_string(),
            target_session: Some(target_session.to_string()),
            owner_provider: provider_id.to_string(),
            intent_epoch,
            // MUST equal the payload's own transport: the executor cross-checks request.transport
            // vs payload.transport and rejects a mismatch as invalid_payload (a rejected notify_parent
            // never wakes the parent). abort_session is always in_process (child sessions are
            // in-process-owned); notify_parent/renudge mirror their payload (in_process for a
            // subagent parent, live_server for a human primary).
            transport: Some(transport.to_string()),
            payload_json,
            next_reconcile_at: now + FINALIZE_DISPATCH_GRACE_MS,
            reconcile_deadline: Some(now + FINALIZE_RECONCILE_DEADLINE_MS),
        })
    }

    /// Receipt half of `run_prompt_landing`: what the durable prompt intent alone says. `Undelivered`
    /// here means only that the receipt does not prove delivery; the transcript may still show
    /// the prompt arrived.
    pub fn run_prompt_receipt(&self, task: &ManagerTaskRecord) -> RunPromptLanding {
        self.run_prompt_receipt_at(task, now_ms())
    }

    pub fn run_prompt_receipt_at(&self, task: &ManagerTaskRecord, now: i64) -> RunPromptLanding {
        let task_id = &task.background_task_id;
        let anchor = task.started_at.unwrap_or(task.time_created);
        match self.ctx.store.revival_prompt_intent(task_id, anchor) {
            Ok(Some(intent)) => return self.revival_intent_receipt(task, &intent, now),
            Ok(None) => (),
            Err(_) => return RunPromptLanding::Pending,
        };
        // A revival claim that reused an already-settled prompt id leaves no intent stamped with
        // this run's anchor, so a delivery recorded before the anchor also marks the run as a
        // revival: the task finished once and was sent back to work.
        match self.ctx.store.list_task_result_declarations(task_id) {
            Ok(results) if results.iter().any(|result| result.snapshotted_at < anchor) => {
                RunPromptLanding::Undelivered
            }
            Ok(_) => RunPromptLanding::FirstRun,
            Err(_) => RunPromptLanding::Pending,
        }
    }

    pub fn revival_intent_receipt(
        &self,
        task: &ManagerTaskRecord,
        intent: &EffectIntent,
        now: i64,
    ) -> RunPromptLanding {
        let receipt = prompt_intent_receipt(intent, now);
        if receipt != RunPromptLanding::Undelivered || !is_revival_account_refusal(intent) {
            return receipt;
        }

        let state = self.worker_reads.run_state(task);
        let failed_runs = state
            .run_sends
            .iter()
            .filter(|(_, send)| send.send_id == intent.effect_id)
            .map(|(run, _)| run.as_str());
        linked_revival_prompt_receipt(
            &self.ctx.store,
            &task.background_task_id,
            failed_runs,
            intent,
            |retry| prompt_intent_receipt(retry, now),
        )
    }

    /// Whether the prompt that started the current run reached the worker session. The prompt
    /// intent's delivered receipt is the authority. The transcript is the second witness because
    /// the receipt can be legitimately absent: an `outcome_unknown` dispatch whose prompt did
    /// land, a settled row pruned during a long run, or a claim whose prompt id was not freshly
    /// stamped. Any message the host created at or after the run anchor proves the session ran a
    /// turn in this run. `messages: None` means no transcript was read, so only a
    /// receipt can prove delivery.
    pub fn run_prompt_landing(
        &self,
        task: &ManagerTaskRecord,
        messages: Option<&[prefrontal_core::manager::canonical::CanonicalMessage]>,
    ) -> RunPromptLanding {
        self.run_prompt_landing_at(task, messages, now_ms())
    }

    pub fn run_prompt_landing_at(
        &self,
        task: &ManagerTaskRecord,
        messages: Option<&[prefrontal_core::manager::canonical::CanonicalMessage]>,
        now: i64,
    ) -> RunPromptLanding {
        let anchor = task.started_at.unwrap_or(task.time_created);
        match self.run_prompt_receipt_at(task, now) {
            RunPromptLanding::Pending | RunPromptLanding::Undelivered
                if messages.is_some_and(|messages| session_activity_since(messages, anchor)) =>
            {
                RunPromptLanding::Landed
            }
            RunPromptLanding::Undelivered if messages.is_none() => RunPromptLanding::Pending,
            landing => landing,
        }
    }

    /// ORPHAN REAPER (slow cadence): abort the landed session of a COMPLETED create_session whose
    /// task is TERMINAL but never bound that session. This closes the ONE crash window the other
    /// paths miss: start_task_body's own dispatch settles the create `completed`, the task
    /// terminalizes UNBOUND concurrently, then the module crashes before the bind aborts the
    /// orphan: a completed create intent is not reconcile-due, and a terminal task is not
    /// `starting`, so neither the reconcile loop nor settled-create-recovery reaps it. Runs BEFORE
    /// prune (which would remove the completed create intent of a terminal task). abort_orphan_
    /// session is idempotent (session-scoped effect_id), so re-running each tick is cheap.
    /// Returns whether EVERY orphan abort was durably recorded this tick (true when there were
    /// none). The caller MUST NOT prune settled create intents on a `false` return: prune deletes a
    /// terminal task's create intent (the only durable record of the landed sessionId), so if an
    /// abort failed to record (transient store error) and prune then ran, the orphan evidence would
    /// be gone and the live runner unrecoverable. Skipping prune for the tick keeps the evidence so
    /// the next tick re-derives + re-aborts (abort_orphan_session is idempotent on a session-scoped
    /// effect_id, so a re-run after a partial success is cheap).
    pub async fn reap_terminal_unbound_create_orphans(&self) -> bool {
        // PAGINATE until drained: list_terminal_unbound_create_orphans now EXCLUDES orphans whose
        // abort already settled, so each successfully-aborted orphan drops out of the next page:
        // the set shrinks monotonically and the loop terminates. Without paging, a backlog > the
        // page size would leave later orphans un-aborted forever while prune (gated on a clean
        // reaper) deleted their evidence. Bounded by MAX_REAP_PAGES so one tick cannot run
        // unboundedly under a pathological backlog (the rest reap next tick; prune is independently
        // self-protecting per-row, so a partial drain never prunes an un-aborted orphan).
        const PAGE: i64 = 64;
        const MAX_REAP_PAGES: usize = 64; // up to 4096 orphans/tick
        let mut all_recorded = true;
        let mut drained = false;
        for _ in 0..MAX_REAP_PAGES {
            let orphans = match self.ctx.store.list_terminal_unbound_create_orphans(PAGE) {
                Ok(v) => v,
                Err(_) => return false, // transient store error → do NOT prune this tick; retry next.
            };
            if orphans.is_empty() {
                drained = true;
                break;
            }
            let mut page_all_recorded = true;
            for (task_id, landed_session, provider) in &orphans {
                if !self
                    .abort_orphan_session(task_id, landed_session, provider)
                    .await
                {
                    all_recorded = false; // abort intent not durable → keep the create-intent evidence.
                    page_all_recorded = false;
                }
            }
            // If NO abort in this page settled durably, the same rows reappear next page (they are
            // still un-aborted) → stop to avoid spinning; next tick retries. A partial page still
            // made progress (the settled ones drop out), so continue.
            if !page_all_recorded {
                break;
            }
            if orphans.len() < PAGE as usize {
                drained = true; // last (partial) page fully handled: the backlog is empty.
                break;
            }
        }
        // Prune is gated on `all_recorded AND drained`: if we hit MAX_REAP_PAGES with a FULL last
        // page (drained=false), there is still un-reaped backlog whose create-intent evidence prune
        // must NOT delete this tick, even though every abort we DID attempt was recorded. Returning
        // true on page-exhaustion would let prune delete a not-yet-reaped orphan's only evidence.
        all_recorded && drained
    }

    /// Whether the task's `create_session` intent settled TERMINAL, or COMPLETED but without a
    /// usable sessionId: a settled FAILURE the reconcile loop will not re-drive.
    pub fn create_intent_settled_failed(&self, task_id: &str) -> bool {
        let create_token = deterministic_create_token(task_id);
        let effect_id = format!("create-{task_id}-{create_token}");
        let Ok(Some(intent)) = self.ctx.store.get_intent(&effect_id) else {
            return false;
        };
        match intent.status {
            EffectStatus::Terminal => true,
            // Completed WITHOUT a usable session is a settled failure. A READ error is NOT a proven
            // failure (fail closed → not "failed", so the caller does not terminalize on a transient
            // store blip): only Ok(None): provably no session: counts as failed.
            EffectStatus::Completed => {
                matches!(self.completed_create_session_id(task_id), Ok(None))
            }
            _ => false,
        }
    }

    /// The session id of a task's `create_session` intent IF it settled `completed` WITH a
    /// sessionId: a create that LANDED a live host session but was never bound to the task (a
    /// crash between the create settle and the bind). The reconcile loop will NOT re-drive a
    /// settled intent, so rehydrate must adopt this session directly or it runs untracked.
    /// The live sessionId a settled `create_session` intent landed for `task_id`, for the
    /// unbound-terminal orphan-abort. Returns:
    ///   - `Ok(Some(id))`: a Completed create intent carries a live sessionId (must be aborted).
    ///   - `Ok(None)`: PROVABLY no landed session (no intent, or not Completed, or no sessionId).
    ///   - `Err(_)`: the intent READ failed: the caller must FAIL CLOSED (do not commit an
    ///     unbound terminal that might be hiding a live runner). Distinguished from `Ok(None)` so a
    ///     transient store error cannot drop a real orphan abort.
    pub fn completed_create_session_id(
        &self,
        task_id: &str,
    ) -> Result<Option<String>, ManagerOpError> {
        let create_token = deterministic_create_token(task_id);
        let effect_id = format!("create-{task_id}-{create_token}");
        let Some(intent) = self
            .ctx
            .store
            .get_intent(&effect_id)
            .map_err(|e| ManagerOpError::store(e.to_string()))?
        else {
            return Ok(None);
        };
        if intent.status != EffectStatus::Completed {
            return Ok(None);
        }
        // A Completed create intent MUST carry a decodable result. Distinguish the cases so the
        // caller (finalize_terminal) can FAIL CLOSED on the ambiguous one instead of treating it as
        // "provably no landed session":
        //   - no result_json, or UNDECODABLE result_json → Err(corrupt_data): the result is
        //     PERMANENTLY unreadable (it will never decode), so there is no recoverable sessionId to
        //     abort. The caller terminalizes the task instead of retrying forever as it would for a
        //     transient store error. Orphan discovery can still find the session by its title token.
        //   - decoded result with NO/empty sessionId → Ok(None): the authentic create-no-session
        //     outcome (the executor only writes {sessionId} when data.id exists), genuinely no
        //     session landed.
        let Some(raw) = intent.result_json.as_deref() else {
            return Err(ManagerOpError::corrupt(format!(
                "completed create intent {effect_id} has no result_json"
            )));
        };
        let parsed: Value = serde_json::from_str(raw).map_err(|e| {
            ManagerOpError::corrupt(format!(
                "completed create intent {effect_id} result_json undecodable: {e}"
            ))
        })?;
        Ok(parsed
            .get("sessionId")
            .and_then(Value::as_str)
            .map(str::to_string)
            .filter(|s| !s.is_empty()))
    }

    /// Whether the task has an UNSETTLED (`sent_pending`/`outcome_unknown`) `create_session`
    /// intent: i.e. a create that the reconcile loop still owns (may yet bind a session). Used
    /// by rehydrate to PRESERVE a no-session `starting` row instead of re-dispatching a second
    /// create. The create effect_id is deterministic from the task_id.
    /// Whether the task's `create_session` intent is still UNSETTLED (sent_pending /
    /// outcome_unknown): i.e. the reconcile loop still owns binding its landed session.
    /// Whether the task's create intent is still UNSETTLED (sent_pending/outcome_unknown: the
    /// reconcile loop owns it and will bind the landed session). Returns `Err` on a store read
    /// error: the caller must FAIL CLOSED (treat unknown as "reconcile-owned" → skip), NEVER fall
    /// through to a rollback that would double-spawn a create the reconcile loop still owns.
    pub fn has_unsettled_create_intent(&self, task_id: &str) -> Result<bool, ManagerOpError> {
        let create_token = deterministic_create_token(task_id);
        let effect_id = format!("create-{task_id}-{create_token}");
        match self.ctx.store.get_intent(&effect_id) {
            Ok(Some(i)) => Ok(matches!(
                i.status,
                EffectStatus::SentPending | EffectStatus::OutcomeUnknown
            )),
            Ok(None) => Ok(false),
            Err(e) => Err(ManagerOpError::store(e.to_string())),
        }
    }

    /// Whether the task has a RECOVERABLE `create_session` intent: unsettled (the reconcile loop
    /// owns it), OR settled completed/terminal (the post-rehydrate settled-create recovery adopts
    /// the landed session / terminalizes the failure). A RETIRED (superseded/not_sent) or missing
    /// intent is NOT recoverable: that `starting` row is a genuine never-dispatched task to
    /// requeue. Used by rehydrate to decide PRESERVE-`starting` vs requeue.
    /// Whether a `starting`/no-session task has a recoverable create intent. Returns `Err` on a
    /// STORE READ error: the BOOT caller must NOT collapse that to `false` (which would roll a
    /// real in-flight `starting` task back to `pending`+requeue → a SECOND create_session →
    /// DOUBLE-SPAWN). A genuine "no such intent" is `Ok(false)`.
    pub fn has_recoverable_create_intent(&self, task_id: &str) -> Result<bool, ManagerOpError> {
        let create_token = deterministic_create_token(task_id);
        let effect_id = format!("create-{task_id}-{create_token}");
        match self.ctx.store.get_intent(&effect_id) {
            Ok(Some(i)) => Ok(matches!(
                i.status,
                EffectStatus::SentPending
                    | EffectStatus::OutcomeUnknown
                    | EffectStatus::Completed
                    | EffectStatus::Terminal
            )),
            Ok(None) => Ok(false),
            Err(e) => Err(ManagerOpError::store(e.to_string())),
        }
    }

    /// Acquire a recovery slot for a task IF it does not already hold one, returning whether THIS
    /// call newly acquired it (so the caller can release it if its follow-up transition loses).
    pub fn acquire_slot_for_recovery(&self, task_id: &str) -> bool {
        let mut guards = self.slot_guards.lock().expect("slot_guards poisoned");
        if guards.contains_key(task_id) {
            return false;
        }
        self.ctx
            .store
            .get_task(task_id)
            .ok()
            .flatten()
            .is_some_and(|task| self.reserve_recovered_task_slot(&task, &mut guards))
    }

    pub(super) fn acquire_recovered_task_slot(&self, task: &ManagerTaskRecord) -> bool {
        let mut guards = self.slot_guards.lock().expect("slot_guards poisoned");
        self.reserve_recovered_task_slot(task, &mut guards)
    }

    fn reserve_recovered_task_slot(
        &self,
        task: &ManagerTaskRecord,
        guards: &mut HashMap<String, ProjectSlot>,
    ) -> bool {
        let task_id = &task.background_task_id;
        if guards.contains_key(task_id) {
            return false;
        }
        let project = QueuedTask::from_record(task, 0).project;
        let Some(slot) = project
            .as_deref()
            .and_then(|project| self.project_slots.reserve(project, None))
        else {
            return false;
        };
        guards.insert(task_id.to_string(), slot);
        true
    }

    /// Normalize only the boot snapshot's version, never a newer row. A lost claim must not
    /// seed a queue entry, slot or candidacy. Store failures propagate so boot can retry.
    pub fn force_task_state(
        &self,
        task: &ManagerTaskRecord,
        task_state: &str,
        status_snapshot: &str,
    ) -> Result<bool, ManagerOpError> {
        if task
            .task_state
            .as_deref()
            .is_some_and(is_terminal_state_token)
        {
            return Ok(false);
        }
        let upd = TaskStateUpdate {
            task_state: Some(task_state.to_string()),
            status_snapshot: Some(status_snapshot.to_string()),
            // "live" is the schema's non-terminal recovery vocabulary (live | terminal |
            // detached): NOT "active" (an undeclared token that any future state-filter
            // keying on "live" would mis-classify).
            recovery_state: Some("live".to_string()),
            ..Default::default()
        };
        let outcome = self
            .ctx
            .store
            .update_task_state(&task.background_task_id, &upd, task.row_version, now_ms())
            .map_err(|e| ManagerOpError::store(e.to_string()))?;
        Ok(matches!(outcome, TaskCasOutcome::Applied { .. }))
    }

    /// The status-poll permits of the module that runs this worker (MAX_POLLS_PER_RUNNER). The
    /// stored owner can't name it: workers on every runner share one owner id. A row that names
    /// no runner, or can't be read, takes the permits of its owner.
    pub fn runner_poll_sem(&self, session_id: &str, owner: &str) -> Arc<tokio::sync::Semaphore> {
        let runner = self
            .ctx
            .store
            .task_placement_for_session(session_id)
            .ok()
            .flatten()
            .map_or_else(|| owner.to_string(), |placement| placement.module);
        Arc::clone(
            self.runner_poll_semaphores
                .lock()
                .expect("runner_poll_semaphores poisoned")
                .entry(runner)
                .or_insert_with(|| Arc::new(tokio::sync::Semaphore::new(MAX_POLLS_PER_RUNNER))),
        )
    }

    pub fn runner_outage_for_task(&self, task: &ManagerTaskRecord) -> bool {
        runs_on_llm_runner(task)
            && self
                .ctx
                .store
                .task_progress(&task.background_task_id)
                .ok()
                .flatten()
                .as_ref()
                .and_then(|current| {
                    crate::task_lifecycle::runner_wait::for_progress(
                        current.task_state.as_deref(),
                        current.session_id.as_deref(),
                        current.progress_json.as_deref(),
                    )
                })
                .is_some()
    }

    pub fn runner_outage_for_session(&self, session_id: &str) -> bool {
        self.ctx
            .store
            .task_progress_by_session(session_id)
            .ok()
            .flatten()
            .as_ref()
            .is_some_and(|task| {
                Self::runner_outage(
                    task.substrate.as_deref(),
                    task.task_state.as_deref(),
                    task.session_id.as_deref(),
                    task.progress_json.as_deref(),
                )
            })
    }

    fn runner_outage(
        substrate: Option<&str>,
        task_state: Option<&str>,
        session_id: Option<&str>,
        progress_json: Option<&str>,
    ) -> bool {
        WorkerSubstrate::parse(substrate).is_some_and(|substrate| substrate.is_llm_runner())
            && crate::task_lifecycle::runner_wait::for_progress(
                task_state,
                session_id,
                progress_json,
            )
            .is_some()
    }

    /// Forget a session's failing-read record once none of its unreadable clocks runs.
    pub fn clear_broca_read_failure_if_readable(&self, session_id: &str, c: &SessionCandidacy) {
        if c.first_read_error_ms.is_none() && c.gate_read_error_since.is_none() {
            self.broca_read_failures
                .lock()
                .expect("broca read failures poisoned")
                .remove(session_id);
        }
    }

    pub fn worker_host_crash_evidence(
        &self,
        task: &ManagerTaskRecord,
        now: i64,
    ) -> Option<(i64, String)> {
        let state = parse_llm_runner_run_state(task);
        // Tasks outlive individual runs. Activity after a reboot or panic proves
        // that crash did not end this run; another run's heartbeat proves nothing.
        let active_at = state.status_run_id().and_then(|run| {
            self.ctx
                .store
                .task_run_heartbeat(&task.background_task_id)
                .ok()
                .flatten()
                .filter(|beat| beat.active_run_id.as_deref() == Some(run))
                .and_then(|beat| beat.active_at)
        });
        let started = task.started_at.unwrap_or(task.time_created);
        self.host_crash_since(active_at.map_or(started, |at| started.max(at)), now)
    }

    pub fn host_crash_since(&self, started: i64, now: i64) -> Option<(i64, String)> {
        if crate::test_mode::active() {
            self.ctx
                .store
                .load_module_config("host-boot-marker")
                .ok()
                .flatten()
                .and_then(|raw| raw.parse::<i64>().ok())
                .filter(|at| *at > started && *at <= now)
                .map(|at| (at, "the host booted after the worker run started".into()))
        } else {
            crate::worker_liveness::host_crash::os_evidence(started, now)
        }
    }

    pub fn retry_broca_context_overflow_preservation<T>(
        control: &crate::worktree::RetryPreservationControl,
        mut preserve: impl FnMut() -> Result<T, String>,
    ) -> Result<T, String> {
        loop {
            // Share the retry snapshot's 180-second total budget: hydration may need several
            // bounded comparisons, but cannot hold a blocking thread and worktree slot forever.
            control
                .check_deadline()
                .map_err(|error| format!("context_overflow_preservation_timeout: {error}"))?;
            let result = preserve();
            if result
                .as_ref()
                .err()
                .is_some_and(|error| error.starts_with("hydration comparison deferred:"))
            {
                std::thread::sleep(Duration::from_millis(100));
                continue;
            }
            return result;
        }
    }

    /// Recover durable answer sources without claiming or presenting them here.
    /// Only a landed inbox receipt consumes the answer.
    pub async fn deliver_answered_user_asks(&self, now: i64) {
        let Ok(asks) = AskStore::list_resolved_unconsumed_user_asks(
            self.ctx.store.as_ref(),
            ASK_DELIVERY_PASS_LIMIT,
        ) else {
            return;
        };
        for ask in asks {
            if matches!(
                ask.purpose,
                AskPurpose::CampaignApproval
                    | AskPurpose::ProviderConsent
                    | AskPurpose::FlowInstallPolicy
            ) {
                continue;
            }
            if let Err(error) = self.ctx.store.inbox_record_ask_answer(&ask.request_id, now) {
                eprintln!(
                    "[ask] record user answer {} failed: {error}",
                    ask.request_id
                );
            }
        }
    }

    /// Recover eligible late FYIs from durable settled asks. The store validates
    /// the captured resolution and eligibility before publishing one native item.
    pub fn recover_provider_consent_notice_items(&self, now: i64) -> Result<usize, ManagerOpError> {
        let asks = self
            .ctx
            .store
            .list_unnotified_provider_consent(
                now.saturating_sub(PROVIDER_CONSENT_NOTICE_ANSWER_GRACE_MS),
                now.saturating_sub(PROVIDER_CONSENT_NOTICE_MAX_AGE_MS),
                ASK_DELIVERY_PASS_LIMIT,
            )
            .map_err(|error| ManagerOpError::store(error.to_string()))?;
        let mut recorded = 0;
        for ask in asks {
            let Some(text) = build_provider_consent_notice_text(&ask) else {
                continue;
            };
            match self
                .ctx
                .store
                .inbox_record_provider_consent_notice(&ask, &text, now)
                .map_err(|error| ManagerOpError::store(error.to_string()))?
            {
                Some(prefrontal_core_store::inbox::CoreNoticeOutcome::Inserted { .. }) => {
                    recorded += 1
                }
                _ => {}
            }
        }
        Ok(recorded)
    }

    pub async fn deliver_provider_consent_notices(&self, now: i64) {
        if let Err(error) = self.recover_provider_consent_notice_items(now) {
            eprintln!(
                "[ask] provider consent FYI recovery failed: {}",
                error.message
            );
        }
    }

    /// The project root of the head that asked the person `ask`, read from the runner
    /// binding it has now. Quiet hours come from that project's config. An ask that isn't
    /// a head's own has none, so it is not proceeded on silence here.
    pub fn ask_head_project_root(&self, ask: &AskRequest) -> Option<String> {
        let agent = self.ctx.store.inbox_user_ask_head(ask).ok().flatten()?;
        self.ctx
            .store
            .runner_head_binding(&agent)
            .ok()
            .flatten()
            .map(|binding| binding.project_root)
    }

    /// Records `text` for the head that asked; the inbox delivers it.
    pub async fn dispatch_ask_wake(
        &self,
        ask: &AskRequest,
        text: String,
    ) -> Result<DispatchOutcome, ManagerOpError> {
        require_system_reminder(&text)?;
        // A mason that never confirmed a loaded plan cannot take the answer;
        // refuse before anything is recorded for delivery.
        let task = self
            .ctx
            .store
            .get_task_by_session(&ask.asker_session_id)
            .map_err(|error| ManagerOpError::store(error.to_string()))?;
        if let Some(reason) = task.as_ref().and_then(|task| {
            crate::llm_runner_consumer::mason_plan_wake_refusal(
                task,
                self.ctx
                    .store
                    .work_item_for_execution(&task.background_task_id)
                    .ok()
                    .flatten()
                    .as_deref(),
            )
        }) {
            return Ok(DispatchOutcome::Terminal {
                error_code: Some(crate::fetch_plan::admission::PLAN_UNAVAILABLE.into()),
                error_json: Some(json!({"message": reason}).to_string()),
            });
        }
        self.ctx
            .store
            .inbox_record_ask_answer(&ask.request_id, now_ms())
            .map_err(|error| ManagerOpError::store(error.to_string()))?;
        // Acceptance is not presentation. The answer remains unconsumed until
        // the inbox attempt receives positive landing evidence.
        Ok(DispatchOutcome::OutcomeUnknown)
    }

    /// Record the current question edition. Delivery belongs to the inbox scheduler,
    /// even when the head has no live host connection at the time of this request.
    pub async fn task_lifecycle_wake_parent_for_ask_op(
        &self,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        let id = req_str(&params, "requestId")?;
        let result = self
            .ctx
            .store
            .inbox_record_ask_wake(&id, now_ms(), false)
            .map_err(|error| ManagerOpError::store(error.to_string()))?;
        Ok(
            json!({"ok": matches!(result,Some(prefrontal_core_store::inbox::CoreNoticeOutcome::Inserted{..}))}),
        )
    }

    pub async fn stream_cut_worktree_head(&self, task: &ManagerTaskRecord) -> Option<String> {
        let worktree = parse_worktree(task)?;
        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            tokio::task::spawn_blocking(move || {
                crate::worktree::resolve_worktree_head_sha(&worktree)
            }),
        )
        .await
        .ok()?
        .ok()?
    }

    pub async fn stream_cut_commit_progress(
        &self,
        task: &ManagerTaskRecord,
        state: &SessionErrorAutoResumeState,
    ) -> bool {
        let Some(previous) = state.stream_cut_resumed_head.as_deref() else {
            return false;
        };
        self.stream_cut_worktree_head(task)
            .await
            .is_some_and(|head| head != previous)
    }
}

fn applied_worker_limit(view: &Value) -> Option<u32> {
    view.pointer("/workers/max_running")
        .and_then(Value::as_u64)
        .map(|limit| limit as u32)
}

fn reports_not_saved(reason: &str) -> ManagerOpError {
    ManagerOpError {
        code: "delivery_capture_failed",
        message: format!("This worker's report files couldn't be saved ({reason}), so settling would lose them. Copy what you need from its checkout, which work(action=\"show\") names. Then settle again with merged_ref and notes that say so; the checkout stays."),
    }
}

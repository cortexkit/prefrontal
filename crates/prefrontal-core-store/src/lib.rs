//! SQLite backend for the prefrontal-core domains over the shared `cortexkit-store`
//! lib. The lib owns the single-writer lease, the durable pragmas, and the
//! namespace-keyed migration runner; this crate owns each domain's migration set
//! (DDL) and domain queries. The pure `prefrontal-core` crate stays rusqlite-free.
//!
//! ONE module, ONE database, ONE lease, SEVERAL namespaces. The keystone for a
//! multi-domain module: a SINGLE [`AlfonsoCoreStore`] opens the descriptor ONCE
//! (one `open_sqlite` = one single-writer lease), then applies an INDEPENDENT
//! migration lineage per domain (`migrate("work_graph", ..)`, later
//! `migrate("peer_messages", ..)` etc.). Every domain trait is implemented over
//! that one handle (in `src/<domain>.rs`). A per-domain store that called
//! `open_sqlite` itself would take its OWN lease and the second domain would
//! collide on the same file, which is exactly why composition lives on one store.

use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
pub mod agent_claims;
pub mod agent_configuration;
pub mod agent_details;
#[cfg(feature = "test-support")]
pub mod agent_details_fixtures;
pub mod agent_facts;
pub mod agent_identity_replica;
pub mod agent_move;
pub mod agent_purpose;
pub mod agent_registry;
mod agent_registry_reconciliation;
mod agent_timeline;
pub mod catalog_plan;
pub mod catalog_reconcile;
pub mod catalog_use;
mod older_schema;
mod retired_plugin_tables;
mod work_activity;
pub use agent_timeline::TimelineRow;
pub mod access_timing;
pub mod approval_activity;
pub mod artifact;
mod ask;
pub mod confirmation_push;
pub mod import_run;
pub mod project_files_watch;
pub mod project_removal;
pub mod quick_sessions;
mod slow_room_write;
pub mod spend_limit_notices;
pub mod unshipped_work_notices;
pub mod user_notice;
pub use user_notice::{NewUserNotice, UserNotice};
mod attachments;
pub mod attribution;
pub mod awaited_work;
pub mod baseline;
pub mod bus_outbox;
pub mod bus_peer;
pub mod bus_reader_position;
mod campaign;
mod campaign_report_graph;
#[cfg(test)]
mod cold_read_test;
pub mod mail_notice;
pub mod restore_check;
#[cfg(any(test, feature = "test-support"))]
pub mod test_agent_view;
#[cfg(any(test, feature = "test-support"))]
pub use campaign::campaign_decode_count_for_test;
pub use campaign::{CampaignLeaseState, WorkShowCampaign, WorkShowRoundZero};
pub use campaign_report_graph::{CampaignReportGraph, CampaignReportMember};
pub mod content_lists;
#[cfg(feature = "test-support")]
pub mod content_watch_fixtures;
#[cfg(any(test, feature = "test-support"))]
pub mod room_hub_fixtures;
mod slice_owner_addenda;
pub use campaign::SpecRefireSuccessor;
pub use campaign::SpecSeatHistory;
pub use slice_owner_addenda::{SliceOwnerAddendum, SliceOwnerDemand};
pub mod catalog_flow;
pub mod catalog_generation;
pub mod change_feed;
#[cfg(test)]
mod change_feed_tests;
pub mod change_journal;
pub mod change_seq;
mod connection_memory;
pub use connection_memory::{ConnectionBytes, ConnectionMemory};
mod consult;
pub mod consult_stall;
pub mod diagnostics;
pub mod digest_events;
pub mod doctor_schema;
pub mod owned_execution_stall;
pub mod presence_delivery;
mod queued_launch;
pub mod startup_damage;
pub mod user_ask_activity;
pub use consult::{ConsultAdmission, ConsultNotifyScope, NOTIFY_STATUS_NO_LONGER_RETAINED};
pub mod consent_card;
mod consult_reports;
mod consult_usage;
mod dead_graph_dispatch;
mod delivery_currentness;
pub mod delivery_snapshot;
mod effects;
pub mod foreign_keys;
mod fresh_session;
pub mod payload_archive;
pub use fresh_session::FreshSessionHeadMessage;
pub mod entorhinal_head_registration;
pub mod entorhinal_residence;
pub mod entorhinal_session_sync;
pub mod fed_handoff;
pub mod flow_install;
pub mod flow_instance;
pub mod flow_owner_cards;
pub mod flow_owner_notice;
pub mod flow_package;
pub mod flow_scope;
pub mod flow_templates;
mod folder_binding;
pub use folder_binding::last_folder_name;
pub mod folder_change;
pub mod fonso_admission;
#[cfg(test)]
mod forced_index_tests;
pub mod harness_delivery;
mod head_availability;
pub mod head_reader;
pub mod replaced_computer;
pub use head_availability::LONGEST_AWAKE_PASS_GAP_MS;
mod held_memory;
pub mod held_worker_ask;
pub mod hire_request;
#[cfg(test)]
mod hire_request_schema_tests;
pub mod inbox;
pub mod knowhow_recording;
pub mod knowhow_vectors;
#[cfg(any(test, feature = "test-support"))]
pub mod legacy_seed;
pub mod local_persona;
pub mod local_time;
mod manager;
pub mod module_hook_permission;
mod observe;
pub mod open_obstacle;
mod overwrite_deleted;
mod ownership;
mod root_approval;
mod sql_int;
pub use ownership::WorkControlTarget;
pub mod page_bundle;
mod peer_messages;
pub mod peer_thread;
pub mod persona_flow_binding;
mod probe_agents;
mod released_here;
pub use peer_thread::PeerThreadMessage;
pub mod chat_commands;
mod replaced_executions;
mod reply_receipt_retention;
pub use replaced_executions::ReplacedExecution;
#[cfg(test)]
mod app_read_pages_tests;
mod persona_ledger;
mod persona_material;
mod persona_source_content;
pub mod phone_message;
mod plugin_access_notice;
pub mod policy_domain;
mod project_identity;
mod provisional_identity;
#[cfg(feature = "test-support")]
mod read_pool_hold;
#[cfg(test)]
mod read_pool_tests;
pub mod request;
#[cfg(test)]
mod slow_read_plans_tests;
#[cfg(feature = "test-support")]
pub use read_pool_hold::ReadPoolHold;
mod delivery_scope_retention;
pub mod mason_report_retry;
#[cfg(test)]
mod mason_report_retry_tests;
mod read_input_revisions;
pub mod relay_record;
mod residence_session;
pub mod restored;
mod retention_prune;
mod retention_writer_budget;
pub mod reviews;
pub mod room_hub;
mod room_residence_identity;
pub mod run_scope;
pub mod runner_head;
pub mod runner_head_plan_persona;
pub mod runner_head_session_hold;
pub mod runner_head_typed;
pub mod runner_history_release;
pub mod runner_session_release;
mod sidekick_journal_retention;
mod spent_row_retention;
mod startup_indexes;
#[cfg(feature = "test-support")]
pub use startup_indexes::sql_for_deferred_indexes;
mod statement_cache;
use statement_cache::size_statement_caches;
#[cfg(any(test, feature = "test-support"))]
mod statement_count;
#[cfg(feature = "test-support")]
pub use statement_count::{measure_pooled_reads_for_test, PooledReadCost};
pub mod store_set_back;
pub mod store_snapshot;
#[cfg(test)]
mod store_snapshot_tests;
pub mod store_time;
mod task_output_retention;
mod task_projection;
pub use task_projection::{
    SessionScopeTokens, TaskIdentity, TaskProgress, TaskPromptInput, TaskPromptStatus,
    TaskRecordedPlan, TaskRouting, TaskRunRevision, TaskWaitToken,
};
mod task_run_summary;
pub use task_run_summary::{TaskRunSummary, TaskSessionPlacement};
pub mod task_census;
pub mod task_read;
#[cfg(test)]
mod task_run_attribution_tests;
pub mod task_run_heartbeat;
mod task_run_observation;
#[cfg(test)]
mod task_run_observation_tests;
mod user_profile;
pub use manager::narrow_task_reads::STARTING_WORKTREE_CHECKOUTS_SQL;
pub use manager::worker_git_seals::WorkerGitCheckoutCursor;
pub use manager::FreshSessionFollowUp;
pub use manager::TaskRoutingDecisions;
pub use manager::TerminalWorkItemCloseOutcome;
pub use manager::WorkerCatalogRecords;
pub use manager::HAS_NONTERMINAL_CHILDREN_SQL;
pub use manager::LIST_CHILDREN_ADMITTED_BEFORE_SQL;
pub use manager::LIST_COMPLETED_WORK_MISSING_DELIVERY_SQL;
pub use manager::LIST_NONTERMINAL_CHILDREN_SQL;
pub use manager::LIST_WORKTREE_RECLAIM_CANDIDATES_SQL;
pub use manager::LIST_WORKTREE_TASK_PATHS_SQL;
pub use manager::RUNNING_BROCA_TASK_BY_PROGRESS_SQL;
pub use manager::TRY_CLEAR_TERMINAL_CHILD_CASCADE_SQL;
pub use manager::WORKTREE_POOL_CANDIDATE_REPOS_SQL;
pub use manager::WORKTREE_POOL_RECENT_LAUNCH_REPOS_SQL;
pub use manager::{SessionTaskRetirement, TaskSlotState};
pub use manager::{
    HAS_PROVIDER_RECOVERY_TASKS_SQL, LIST_PROVIDER_RECOVERY_TASKS_SQL,
    LIST_TASK_OWNERS_FOR_PROVIDER_RECOVERY_SQL,
};
pub use retention_prune::TERMINAL_PAYLOAD_AGING_CANDIDATES_SQL;
pub mod board_generations;
pub mod board_records;
#[cfg(test)]
mod board_test_fixture;
pub use board_generations::BoardSubscriptionRebuilder;
mod board_versions;
mod fleet_status;
mod role_good_revision;
mod role_good_revision_retention;
pub mod room_board_proposals;
mod rooms;
pub use fleet_status::{
    fleet_status_input_tables, FleetAgent, FleetAsksPart, FleetBoardLanes, FleetBoardPart,
    FleetBoardStamp, FleetDndLayer, FleetGroup, FleetGroupFailure, FleetLaneSummary,
    FleetLastTurnFailure, FleetPause, FleetRead, FleetResidenceStamp, FleetStatusReadError,
};
pub use released_here::ReleasedHere;
pub use residence_session::{
    address_session_text, address_value_session, residence_session_for_display,
    residence_session_when_live,
};
#[doc(hidden)]
pub use rooms::room_list_rows_listed;
#[cfg(any(test, feature = "test-support"))]
pub use rooms::AppRoomPostsRead;
pub use rooms::{board_agent_read::reports_check_in, fleet_waits};
pub use rooms::{
    flow_post::FlowRoomPost, wait_reads::RoomWaitPost, AgentBoardState, AgentBoardStateReply,
    AppRoomPost, AppRoomPostsSnapshot, AppRoomRead, BoardNoticeWaiters, FlowBoardStoreError,
    RoomListWatchRow, RoomPostComputer,
};
mod closed_execution_reclaim;
pub mod routing_report;
mod routing_wait;
mod scope_kill;
pub mod sealed_part_registration;
pub mod session_description;
pub mod session_scope;
mod tool_permission;
pub mod worker_describe;
pub mod worker_escape;
pub mod worker_prompt;
pub use tool_permission::ToolPermissionNoticeReceipt;
mod consult_pause;
mod worker_pause;
pub use ask::review_news::PendingReviewNews;
pub use ask::FilingHead;
pub use ask::ASK_ATTACHMENTS_MAX_BYTES;
pub use ask::ASK_OPENED_AGAIN_FAMILY;
pub use ask::DECLINE_REPLY_REFUSAL;
pub use ask::LIST_BOARD_ASKS_SQL;
pub use ask::{AppAskCursor, AppAskScope, APP_ASK_PAGE_SIZE};
pub use ask::{AskCompletionCall, AskCompletionOrigin, AskToolCompletion};
pub use ask::{
    AskListFilter, AskListKey, AskListPage, AskListRow, AskListScope, AskListTo,
    ASK_LIST_EXCERPT_CHARS, ASK_LIST_LIMIT,
};
pub use consult_pause::{ConsultPause, ConsultPauseAttempt};
pub use effects::{
    ask_reminder_framing_key, AskReminder, AskReminderRecheck, HostQueuedIntent, OwnerHeldIntent,
    ASK_REMINDER_RESOLVED_REASON, COMPLETION_RUN_SUPERSEDED_REASON,
    COMPLETION_WORK_RESOLVED_REASON, CREATE_ORPHAN_CANDIDATES_SQL, DUE_ORDINARY_CLAUSE,
    DUE_QUIET_HELD_CLAUSE, DUE_QUIET_HELD_INDEX, EFFECT_INTENT_TOMBSTONE_RETENTION_MS,
    LOGICAL_DELIVERY_SIBLING_PREDICATE, SELECT_INTENT, UNDELIVERED_WAKE_NOTICE_PREFIX,
    UNDELIVERED_WAKE_PREDICATE, WORKER_STALL_OBSOLETE_REASON,
};
pub use rooms::{
    board_op_name, canonical_room_mention_name, check_board_update_counts, lane_item_id,
    normalize_lane_item_text, FlowBoardOperation, FlowBoardWait, BOARD_ITEM_FOLLOW_UP_CAP,
    BOARD_LANE_CAP, BOARD_LANE_ITEM_CAP, BOARD_LANE_ITEM_TEXT_CAP, BOARD_LANE_LIVE_BLOCKS_SQL,
    BOARD_LANE_STATUS_CAP, BOARD_LANE_TITLE_CAP, BOARD_LIVE_BLOCKS_SQL,
    BOARD_STATUS_TEXT_MAX_CHARS, FLEET_BOARD_STATUSES_SQL, ROOM_HEAD_SEQ_SQL,
};
pub use worker_pause::{TaskHold, TaskPause, PAUSE_BLOCKED_EFFECT_TYPES};
mod sidekick;
pub mod sidekick_progress;
pub mod sidekick_title;
pub use sidekick::{SessionStopTargets, WorkerToolCallRow};
mod spec_decision;
mod spec_evidence_regather;
mod spec_merge_emission;
pub mod spec_status;
#[cfg(test)]
mod task_state_token_tests;
mod terminal_tombstone;
pub mod wake_delivery;
pub mod wake_policy;
mod work_graph;
#[cfg(feature = "test-support")]
pub mod work_graph_fixtures;
pub mod work_graph_read;
mod work_id_presence;
pub mod work_list;
mod work_policy_refusal;
pub mod work_score_report;
pub mod work_status;
mod work_waiting_indexes;
pub mod workspace_read;
pub use ask::PRUNE_RESOLVED_ASKS_SQL;
pub use ask::{
    departed_ask_key, is_retryable_push_status, push_retry_backoff_ms, DuePushRedispatch,
    MissingAskPush, PushPhoneAck, PushRetryPolicy,
};
pub use observe::PRUNE_OBSERVE_RUNS_SQL;
pub use peer_messages::PRUNE_SETTLED_PEER_MESSAGES_SQL;
pub use work_graph::dispatch_discard::{
    dispatch_attempt_is_uncharged, dispatch_delivery_discarded,
};
#[cfg(feature = "test-support")]
pub use work_graph::{dispatch_intent_decodes_on_this_thread, work_item_decodes_on_this_thread};
pub use work_graph::{
    dispatch_refused_before_admission, spec_dispatch_check_view, BoardReviewContext,
    BoardReviewExecution, BoardReviewPage, CampaignItemCancellation, CampaignRestampDelivery,
    CampaignRestampInput, CampaignRestampPaths, CampaignRestampRefusal,
    CampaignRestampVerification, CampaignRestampVerified, CampaignSiblingDeclaration,
    CommitMapRestampCandidate, CommitMapRestampStamp, CorrectionError, DispatchDeliveryRepair,
    DispatchReconcileIntent, DispatchRetryHeader, DispatchTaskStatus, DropFenceWaitsOutcome,
    RescoreRefusal, SettledSpecGraph, SpecGraphProjection, SpecGraphState, SpecPartialClosePlan,
    SpecVerificationLeaf, UnsettledWorkContext, UnsettledWorkExecution, WorkAliasCandidate,
    WorkDeliverySelection, WorkGraphRefusal, BOARD_WORK_ITEMS_SQL,
    FINALIZED_NOTICE_REPAIR_WINDOW_MS, LIST_CHILD_WORK_ITEMS_SQL, LIST_WORK_ITEMS_BY_STATUS_SQL,
    LIST_WORK_ITEMS_SQL, SPEC_PARTIAL_CLOSE_GRACE_MS, STRANDED_EXECUTION_CANDIDATES_SQL,
    WORK_EXECUTION_RECONCILE_LIMIT,
};

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use cortexkit_store::{open_sqlite, DriveCacheFlush, MigrationOutcome, StoreError};
use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};
use rusqlite::{Connection, OpenFlags};

pub use agent_registry::{
    resolve_live_agent_by_session_sql, FIND_LIVE_AGENT_BY_RESIDENCE_SESSION_SQL,
    RESOLVE_LIVE_AGENT_BY_SESSION_SQL,
};
pub use artifact::{
    valid_artifact_digest, valid_artifact_id, AdoptCommittedAttachment, ArtifactAssociation,
    ArtifactBlobRecord, ArtifactChunk, ArtifactKind, ArtifactQueryScope, ArtifactRecord,
    CreateArtifact, ImageDimensions,
};
pub use ask::{
    parse_campaign_approval_answer, AskAnswerAuthority, AskArtifactPointer, AskAttachment,
    AskAttachmentDigest, AskClosedState, AskContextAppend, AskExtras, AskProceedSnapshot,
    AskPushDelivery, AskRefusal, AskReminderState, AskRevision, AskThreadEntry, AskWriteError,
    CampaignApprovalAnswer, CountdownClock, KeepForLaterChange, KeptForLater, RunningCountdown,
    UpdateUserAskInput, UpdateUserAskResult, WorkSurfacePendingAsks, ASK_APPEND_REPEAT_WINDOW_MS,
    ASK_ATTACHMENT_TOO_LARGE, ASK_CAMPAIGN_APPROVAL_IMMUTABLE,
    ASK_INVALID_CAMPAIGN_APPROVAL_ANSWER, ASK_KEPT_FOR_LATER_FAMILY, ASK_NOT_FOUND, ASK_NOT_OPEN,
    ASK_NOT_USER_ASK, ASK_REMINDER_BASE_INTERVAL_MS, ASK_REMINDER_DEADLINE_WARNING_MS,
    ASK_REMINDER_MAX_INTERVAL_MS, ASK_SPEC_REFIRE_PENDING, ASK_THREAD_ATTACHMENTS_REFERENCED,
    ASK_TOOL_PERMISSION_ANSWER,
};
pub use attachments::{AttachmentUploadRecord, CreateAttachmentUpload};
pub use consult::catalog_hold;
pub use consult::merge_reads::{MergeDriveRead, MergeDriveWork};
pub use consult::partial_member_verdict::PartialMemberVerdictOutcome;
pub use consult::partition_display::PartitionChildDisplay;
pub use consult::seat_recording::{
    SeatRecordAck, SeatRecordInput, SeatRecordItem, SeatRecordRefusal, SeatRecordTool,
};
pub use consult::{list::ConsultListRecord, ConsultGlance, ConsultObservationRecord};
pub use consult::{CallerConsultActivity, StaleCallerConsult, GET_LLM_ATTEMPT_BY_SESSION_SQL};
pub use consult_reports::{
    AnnouncedConsultReport, ConsultReportCursor, EndedConsultReports, FailedSpecReport,
};
pub use consult_usage::{ConsultUsageModel, ConsultUsageSummary, KeptConsultUsage};
pub use observe::ObserveRunRecord;
/// Compatibility export for dispatch code that still uses directory-based scopes.
/// Preserve the supplied path spelling exactly; do not canonicalize it or access
/// the filesystem to resolve it.
pub use peer_messages::{
    retained_origin as canonical_peer_scope, PeerInboxRecipient, PeerResendRecipient,
    COUNT_INBOX_FOR_RECIPIENT_SQL, LIST_INBOX_FOR_RECIPIENT_SQL,
};
pub use persona_ledger::{
    ExpectedPersonaActive, PersonaActivationChange, PersonaActivationInput,
    PersonaActivationRecord, PersonaActivationTarget, PersonaActiveRevision, PersonaAssemblyInput,
    PersonaAssemblyRecord, PersonaLedgerError, PersonaLedgerScope, PersonaPointerWrite,
    PersonaRenderRecord, PersonaRenderWrite, PersonaRetentionConfig, PersonaRetentionReport,
    PersonaRevisionRecord, PersonaRevisionWrite, PersonaRollbackInput, PersonaRollbackRevision,
    PersonaServeCorrelation, PersonaServedMaterialRecord, PersonaTargetExpansion,
    SINGLETON_ROLE_ORDER,
};
pub use prefrontal_core::work_graph::types::CampaignDeliveryRejectionOutcome;
pub use project_identity::{IdentityIntegrityError, ProjectIdentitySnapshot};
pub use provisional_identity::{ProvisionalIdentityRole, ProvisionalIdentityRow};
pub use rooms::{
    operator_identity, FleetBoardStatus, OperatorRoomCaller, OperatorRoomMutationAction,
    RemoveRoomMemberInput, RoomMemberTarget, RoomPermissions, REMOVED_BY_OPERATOR_REASON,
    REMOVE_PERSON_REFUSAL,
};
pub use spec_decision::{
    spec_decision_edition, InsertSpecDecisionInput, SpecDecisionKind, SpecDecisionRecord,
    SpecDecisionVerdict, OWNER_LOOP_ANSWER_RULING_SOURCE, OWNER_LOOP_GUIDANCE_RULING_SOURCE,
    SPEC_MINT_ONLY_FIRE_TRIGGER_PREFIX,
};
pub use spec_evidence_regather::{
    SpecEvidenceRegatherRecord, SpecEvidenceRegatherSettle, SpecRegatherAnswer,
    SpecRegatherQuestion, SpecRegatherSnippetSource, SpecRegatherUnanswered,
    SPEC_EVIDENCE_REGATHER_SUBJECT,
};
pub use spec_merge_emission::{
    SpecMergeEmissionError, SpecMergeEmissionRecord, SpecRulingApplicationRecord,
    SpecRulingApplicationSettle, SPEC_RULING_APPLICATION_SUBJECT, SPEC_SECTION_BUDGET_REFUSALS_KEY,
};
pub use terminal_tombstone::TerminalTombstone;
pub mod background_pass;

/// The lease/descriptor namespace. The daemon delivers `storage_namespace:
/// "default"` (one DB per module); the PER-DOMAIN migration namespaces
/// ("work_graph", ...) are separate strings passed to `migrate()` and do NOT
/// affect the lease. The dev descriptor matches the daemon's "default" so dev and
/// delivered behave identically.
const STORAGE_NAMESPACE: &str = "default";

const FREELIST_RECLAIM_RATIO_PERCENT: i64 = 15;
const FREELIST_RECLAIM_MIN_STORE_BYTES: i64 = 256 * 1024 * 1024;

/// A store failure: the text callers have always received, plus what kind of
/// failure it is.
///
/// Callers that pick a reply code from a store failure read [`Self::kind`] and
/// never the text, so rewording a message cannot change how it is classified.
/// The kind is decided where the database driver's typed error is still in
/// hand (see [`CoreStoreErrorKind::of_driver_error`]); errors built from plain
/// text with [`Self::new`] are [`CoreStoreErrorKind::Other`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoreStoreError {
    message: String,
    kind: CoreStoreErrorKind,
    retryable_busy: bool,
    read_pool_exhausted: bool,
    open_obstacle: Option<open_obstacle::OpenObstacle>,
    startup_damage: Option<startup_damage::StartupDamage>,
}

/// What a [`CoreStoreError`] reports.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CoreStoreErrorKind {
    /// The store refused the request with one of its named refusals.
    Refused(StoreRefusal),
    /// A query expected a row and found none.
    NotFound,
    /// A database constraint (unique key, foreign key, check) rejected a write.
    Constraint,
    /// Another connection held the database busy or locked.
    Busy,
    /// Any other database-driver failure.
    Backend,
    /// A failure the store or the shared store library described in its own
    /// words (lease, migration, validation, or a refusal with no named code).
    Other,
}

/// Named refusals a store raises inside a transaction.
///
/// A closure run on the shared connection can only return a
/// `rusqlite::Error`, so a refusal travels as
/// `rusqlite::Error::InvalidParameterName(payload)` (the same carrier
/// [`StoreFailure`] and the flow-board stores read). Raise sites build the
/// payload with [`Self::error`] or [`Self::error_with`], and the connection
/// wrappers decode it back with [`Self::from_payload`] before the error becomes
/// text, so both directions share one spelling per refusal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoreRefusal {
    AcceptedBeforeExchange,
    /// An agent's carried state is currently frozen for a move; retry later.
    AgentMoveFrozen,
    /// The agent's data was released to another computer; do not retry here.
    AgentMoveReleased,
    ProjectFolderChanging,
    /// A named head-reader call cannot be reopened after its lease ends.
    HeadReaderCallEnded,
    /// Only the hiring operation's welcome message may be the first send while
    /// its hire request is unfinished.
    HireUnfinished,
    /// A request id was reused with different arguments or a different settlement.
    IdempotencyConflict,
    /// A wake fire was recorded again under the same input key with different content.
    WakeFireInputConflict,
    /// A flow sink receipt key was reused for a different request.
    SinkInputConflict,
    /// The flow version is not installed or its approval was revoked.
    SinkFlowNotInstalled,
    /// The flow has no grant to set that agent's status.
    SinkStatusTargetNotGranted,
    /// The flow has no grant for that sink target.
    SinkTargetNotGranted,
    /// The requested code does not match the approved flow version.
    SinkFlowHashMismatch,
    /// A status tag is not a valid status label.
    SinkStatusTagInvalid,
    /// The manifest's status group is not a valid status label.
    SinkStatusGroupInvalid,
    /// A status tag was given but the sink declares no status group.
    SinkStatusGroupMissing,
}

impl StoreRefusal {
    const ALL: [StoreRefusal; 16] = [
        StoreRefusal::AcceptedBeforeExchange,
        StoreRefusal::AgentMoveFrozen,
        StoreRefusal::AgentMoveReleased,
        StoreRefusal::ProjectFolderChanging,
        StoreRefusal::HeadReaderCallEnded,
        StoreRefusal::HireUnfinished,
        StoreRefusal::IdempotencyConflict,
        StoreRefusal::WakeFireInputConflict,
        StoreRefusal::SinkInputConflict,
        StoreRefusal::SinkFlowNotInstalled,
        StoreRefusal::SinkStatusTargetNotGranted,
        StoreRefusal::SinkTargetNotGranted,
        StoreRefusal::SinkFlowHashMismatch,
        StoreRefusal::SinkStatusTagInvalid,
        StoreRefusal::SinkStatusGroupInvalid,
        StoreRefusal::SinkStatusGroupMissing,
    ];

    /// The payload text this refusal is raised with, before any detail.
    pub const fn payload(self) -> &'static str {
        match self {
            StoreRefusal::AcceptedBeforeExchange => restored::accepted_before::CODE,
            StoreRefusal::AgentMoveFrozen => "agent_move_frozen",
            StoreRefusal::AgentMoveReleased => "agent_move_released",
            StoreRefusal::ProjectFolderChanging => "project_folder_changing",
            StoreRefusal::HeadReaderCallEnded => "head_reader_call_ended",
            StoreRefusal::HireUnfinished => "hire_unfinished",
            StoreRefusal::IdempotencyConflict => "idempotency_conflict",
            // Raised as a full sentence; the wording is what callers have
            // always been sent, so it is kept as the refusal's spelling.
            StoreRefusal::WakeFireInputConflict => {
                "wake fire input_key conflicts with recorded content"
            }
            StoreRefusal::SinkInputConflict => "sink_input_conflict",
            StoreRefusal::SinkFlowNotInstalled => "sink_flow_not_installed",
            StoreRefusal::SinkStatusTargetNotGranted => "sink_status_target_not_granted",
            StoreRefusal::SinkTargetNotGranted => "sink_target_not_granted",
            StoreRefusal::SinkFlowHashMismatch => "sink_flow_hash_mismatch",
            StoreRefusal::SinkStatusTagInvalid => "sink_status_tag_invalid",
            StoreRefusal::SinkStatusGroupInvalid => "sink_status_group_invalid",
            StoreRefusal::SinkStatusGroupMissing => "sink_status_group_missing",
        }
    }

    /// The refusal as the error a transaction closure returns.
    pub fn error(self) -> rusqlite::Error {
        rusqlite::Error::InvalidParameterName(self.payload().to_owned())
    }

    /// The refusal with a human-readable detail, raised as `<payload>: <detail>`.
    pub fn error_with(self, detail: impl std::fmt::Display) -> rusqlite::Error {
        rusqlite::Error::InvalidParameterName(format!("{}: {detail}", self.payload()))
    }

    /// Recovers the refusal from a carrier payload: the bare payload, or the
    /// payload followed by `: ` and a detail. Any other text is not a named
    /// refusal.
    pub fn from_payload(payload: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|refusal| {
            payload
                .strip_prefix(refusal.payload())
                .is_some_and(|rest| rest.is_empty() || rest.starts_with(": "))
        })
    }
}

impl CoreStoreErrorKind {
    /// Classifies a database-driver error while its type is still known.
    pub fn of_driver_error(error: &rusqlite::Error) -> Self {
        match error {
            rusqlite::Error::InvalidParameterName(payload) => StoreRefusal::from_payload(payload)
                .map_or(CoreStoreErrorKind::Other, CoreStoreErrorKind::Refused),
            rusqlite::Error::QueryReturnedNoRows => CoreStoreErrorKind::NotFound,
            rusqlite::Error::SqliteFailure(failure, Some(payload))
                if failure.extended_code == rusqlite::ffi::SQLITE_CONSTRAINT_TRIGGER
                    && payload == StoreRefusal::AgentMoveFrozen.payload() =>
            {
                CoreStoreErrorKind::Refused(StoreRefusal::AgentMoveFrozen)
            }
            rusqlite::Error::SqliteFailure(failure, _) => match failure.code {
                rusqlite::ErrorCode::ConstraintViolation => CoreStoreErrorKind::Constraint,
                rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked => {
                    CoreStoreErrorKind::Busy
                }
                _ => CoreStoreErrorKind::Backend,
            },
            _ => CoreStoreErrorKind::Backend,
        }
    }
}

/// Prefix `CoreStoreError`'s Display puts in front of every message except a
/// breaker schema-skew report.
const DISPLAY_PREFIX: &str = "prefrontal store: ";

/// Prefix [`CoreStoreError::backend`] writes in front of a database-driver
/// failure. It is the same text the shared store library renders for its
/// `Backend` variant, so callers keep receiving exactly the messages they
/// received before the prefix was written here.
const BACKEND_PREFIX: &str = "storage backend: ";

const RETRYABLE_BUSY_PREFIX: &str = "prefrontal store: storage backend: [retryable-store-busy] ";

// Domain errors carry rendered strings, so also recognize the legacy prefix `prefrontal-core store: `.
const LEGACY_DISPLAY_PREFIX: &str = "prefrontal-core store: ";
const LEGACY_RETRYABLE_BUSY_PREFIX: &str =
    "prefrontal-core store: storage backend: [retryable-store-busy] ";

/// How SQLite renders `rusqlite::Error::InvalidParameterName`. Stores raise
/// their own refusals inside a transaction as that error, because a closure run
/// on the shared connection can only return a `rusqlite::Error`.
const REFUSAL_CARRIER: &str = "Invalid parameter name: ";

impl CoreStoreError {
    /// A failure described only by its text; its kind is
    /// [`CoreStoreErrorKind::Other`].
    pub fn new(message: String) -> Self {
        Self::with_kind(message, CoreStoreErrorKind::Other)
    }

    pub fn with_kind(message: String, kind: CoreStoreErrorKind) -> Self {
        Self {
            message,
            kind,
            retryable_busy: false,
            read_pool_exhausted: false,
            open_obstacle: None,
            startup_damage: None,
        }
    }

    /// A failure to take the store's lease or to open its file.
    fn opening(error: cortexkit_store::StoreError) -> Self {
        let open_obstacle = open_obstacle::OpenObstacle::of_store_error(&error);
        Self {
            open_obstacle,
            ..Self::opening_domain(error)
        }
    }

    /// Why the store couldn't be opened, if the reason lies outside the store
    /// and can pass by itself.
    pub fn open_obstacle(&self) -> Option<open_obstacle::OpenObstacle> {
        use open_obstacle::OpenObstacle;
        self.open_obstacle
            .or_else(|| (self.kind == CoreStoreErrorKind::Busy).then_some(OpenObstacle::Held))
            .or_else(|| OpenObstacle::of_text(&self.message))
    }

    /// Recover only the marker written by the connection wrappers, not a guess
    /// from SQLite's human-readable error message. Domain errors carry strings.
    pub fn retryable_busy_message(rendered: &str) -> Option<String> {
        let mut inner = rendered;
        // Domain error Display implementations add these literal carriers.
        // Never search arbitrary driver text for the retry-safety marker.
        while let Some(rest) = [
            "ask store: ",
            "campaign store: ",
            "consult store: ",
            "effect store: ",
            "hire store: ",
            "hire lifecycle store: ",
            "hire invitation store: ",
            "manager store: ",
            "work-graph store: ",
            "hire material store: ",
            "org snapshot store: ",
            "org ask store: ",
            "org effect store: ",
        ]
        .iter()
        .find_map(|prefix| inner.strip_prefix(prefix))
        {
            inner = rest;
        }
        inner
            .strip_prefix(RETRYABLE_BUSY_PREFIX)
            .or_else(|| inner.strip_prefix(LEGACY_RETRYABLE_BUSY_PREFIX))
            .map(|message| {
                let carriers = &rendered[..rendered.len() - inner.len()];
                format!("{carriers}{DISPLAY_PREFIX}{BACKEND_PREFIX}{message}")
            })
    }

    /// The message without the `prefrontal store: ` prefix Display adds.
    pub fn message(&self) -> &str {
        &self.message
    }

    pub fn kind(&self) -> CoreStoreErrorKind {
        self.kind
    }

    /// No pooled connection was available; the read never entered SQLite.
    pub fn read_pool_exhausted(&self) -> bool {
        self.read_pool_exhausted
    }

    /// Whether the store was only busy and the request has written nothing yet,
    /// so sending it again is safe.
    pub fn can_retry(&self) -> bool {
        self.retryable_busy
    }

    /// The named refusal this error carries, if it is one.
    pub fn refusal(&self) -> Option<StoreRefusal> {
        match self.kind {
            CoreStoreErrorKind::Refused(refusal) => Some(refusal),
            _ => None,
        }
    }

    pub fn is_move_frozen_message(rendered: &str) -> bool {
        matches!(StoreFailure::decode(rendered), StoreFailure::Refusal(payload)
            if payload == StoreRefusal::AgentMoveFrozen.payload())
    }

    pub fn move_released_detail(rendered: &str) -> Option<&str> {
        match StoreFailure::decode(rendered) {
            StoreFailure::Refusal(payload) => payload.strip_prefix("agent_move_released: "),
            _ => None,
        }
    }

    /// Converts a failure from the shared connection. A driver failure is the
    /// only kind of error given the backend prefix, which lets
    /// [`StoreFailure::decode`] tell a database failure apart from a message
    /// the store wrote itself after both have been turned into plain text.
    /// Lease, fencing and other store-library failures keep their own wording
    /// and are not marked.
    pub fn backend(error: cortexkit_store::StoreError) -> Self {
        let startup_damage = startup_damage::StartupDamage::from_store_error(&error);
        let mut converted = match error {
            cortexkit_store::StoreError::Backend(message)
            | cortexkit_store::StoreError::Damaged(message) => Self::with_kind(
                format!("{BACKEND_PREFIX}{message}"),
                CoreStoreErrorKind::Backend,
            ),
            other => Self::new(other.to_string()),
        };
        converted.startup_damage = startup_damage;
        converted
    }

    /// Like [`Self::backend`], but keeps the kind of the driver error the
    /// closure returned. The shared store library turns that error into text,
    /// so the connection wrappers classify it first and pass the kind here.
    fn from_connection(
        error: cortexkit_store::StoreError,
        closure_error: Option<CoreStoreErrorKind>,
    ) -> Self {
        let mut converted = Self::backend(error);
        if let Some(kind) = closure_error {
            converted.kind = kind;
            if kind == CoreStoreErrorKind::Refused(StoreRefusal::AgentMoveFrozen) {
                converted.message = format!(
                    "{BACKEND_PREFIX}{REFUSAL_CARRIER}{}",
                    StoreRefusal::AgentMoveFrozen.payload()
                );
            }
        }
        converted
    }
}

impl std::fmt::Display for CoreStoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.message.starts_with("breaker_schema_skew:") {
            f.write_str(&self.message)
        } else if self.retryable_busy {
            write!(
                f,
                "{RETRYABLE_BUSY_PREFIX}{}",
                self.message
                    .strip_prefix(BACKEND_PREFIX)
                    .unwrap_or(&self.message)
            )
        } else {
            write!(f, "{DISPLAY_PREFIX}{}", self.message)
        }
    }
}

impl std::error::Error for CoreStoreError {}

/// What a store failure is, recovered from its text.
///
/// Domain store errors (the work graph's, for one) hold a store failure as a
/// plain string, so the driver's error type is gone by the time a dispatch
/// surface picks a wire code. Classifying that string by the words it contains
/// turns a database failure that happens to mention a table such as
/// `work_dispatch_intent` into a caller error. Only two exact renderings are
/// trusted instead:
/// - a refusal raised inside a transaction, carried as
///   `Invalid parameter name: <refusal>`;
/// - a driver failure built by [`CoreStoreError::backend`], whose rendering
///   starts with `prefrontal store: storage backend: `.
///
/// Anything else was written by the store itself, or came from the lease or
/// the read-only breaker connection, and is reported as [`StoreFailure::Unmarked`]
/// so each caller keeps the classification it already applies to such text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoreFailure<'a> {
    /// A refusal the store raised inside a transaction; holds the refusal text
    /// without the carrier.
    Refusal(&'a str),
    /// The database driver failed. The text describes that failure and must
    /// not be classified by the words it contains. (Text that also holds the
    /// refusal carrier decodes as a refusal instead; see `decode`.)
    Backend,
    /// Neither marker is present.
    Unmarked,
}

impl<'a> StoreFailure<'a> {
    /// Decodes the rendered text of a store failure, as it reaches a domain
    /// error through `CoreStoreError`'s Display. A refusal carrier wins over
    /// the backend marker, because a carried refusal is also rendered with it.
    pub fn decode(rendered: &'a str) -> Self {
        if let Some(at) = rendered.find(REFUSAL_CARRIER) {
            return StoreFailure::Refusal(&rendered[at + REFUSAL_CARRIER.len()..]);
        }
        let is_backend = rendered
            .strip_prefix(DISPLAY_PREFIX)
            .or_else(|| rendered.strip_prefix(LEGACY_DISPLAY_PREFIX))
            .is_some_and(|message| message.starts_with(BACKEND_PREFIX));
        if is_backend {
            StoreFailure::Backend
        } else {
            StoreFailure::Unmarked
        }
    }
}

fn breaker_read_error(error: rusqlite::Error) -> CoreStoreError {
    let message = error.to_string();
    // SQLite reports missing schema objects as SQLITE_ERROR, just like syntax
    // errors. Only known schema mismatches should be labeled as breaker skew;
    // contention, read-only writes and other failures retain their real cause.
    let failure = match &error {
        rusqlite::Error::SqliteFailure(failure, _)
        | rusqlite::Error::SqlInputError { error: failure, .. } => Some(failure),
        _ => None,
    };
    let schema_skew = failure.is_some_and(|failure| {
        failure.code == rusqlite::ErrorCode::SchemaChanged
            || (failure.extended_code == rusqlite::ffi::SQLITE_ERROR
                && (message.starts_with("no such table:")
                    || message.starts_with("no such column:")))
    });
    let kind = CoreStoreErrorKind::of_driver_error(&error);
    if schema_skew {
        CoreStoreError::with_kind(format!("breaker_schema_skew: {message}"), kind)
    } else {
        CoreStoreError::with_kind(message, kind)
    }
}

/// Counts from the fleet-wide board live-set cleanup, including the safety checks used to confirm that its retirement filter was safe.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BoardLiveSetCleanupReport {
    pub boards_examined: i64,
    pub chat_matched: i64,
    pub total_live_blocks: i64,
    pub independent_chat_rows: i64,
    pub artifact_timestamp_skips: i64,
    pub artifact_retired: i64,
    pub applied: bool,
    pub refusal: Option<String>,
}

/// One board room retired because its owning session no longer exists: no
/// agent row lives at that session, no registered head agent owns the board,
/// and nothing was written to the room since before the idle cutoff.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeadSessionBoardRetirement {
    pub room_id: String,
    pub owner_harness: String,
    pub owner_session_id: String,
    /// Newest write to the room (event or live-block projection) before retirement.
    pub newest_activity_at_ms: i64,
    pub blocks_retired: usize,
}

/// Test-support store construction: copy a per-binary migrated template and
/// open it, replacing the full migration ladder per fresh store with a file
/// copy and a no-op ladder pass. Semantically
/// identical to `open` on an empty path (the template IS an `open` product).
/// Keyed on the running binary's identity (path, len, mtime) so any rebuild
/// mints a fresh template; concurrent builders race benignly through an
/// atomic rename of identical artifacts. Hidden rather than cfg(test) so
/// sibling crates' test helpers can reach it; production code must keep
/// calling `open`.
#[doc(hidden)]
pub fn open_migrated_for_tests(
    descriptor: &StorageDescriptor,
) -> Result<AlfonsoCoreStore, CoreStoreError> {
    enable_test_ambient_root();
    let _ = copy_migrated_template_for_tests(descriptor);
    let store = AlfonsoCoreStore::open(descriptor)?;
    store.head_availability.assume_awake_for_tests();
    Ok(store)
}

/// Seed an isolated store with the production agent-identity schema for tests
/// that do not exercise migration. Do not copy over an existing store.
#[doc(hidden)]
pub fn open_cut_migrated_for_tests(
    descriptor: &StorageDescriptor,
) -> Result<AlfonsoCoreStore, CoreStoreError> {
    let _ = copy_test_template(descriptor, TestTemplateMode::CutRelease);
    AlfonsoCoreStore::open_cut_release(descriptor)
}

#[derive(Clone, Copy, Hash)]
enum TestTemplateMode {
    Default,
    CutRelease,
}

/// Seed a fresh test database before starting a module that will open it.
/// Catalog registration precedes the module's store open, so building the schema
/// here keeps migration work outside the first wire request's response budget.
/// Existing databases are left intact for restart and migration fixtures.
/// The schema follows `AlfonsoCoreStore::open` in this build: fault-seams builds
/// use fixtures with a writable local agent registry, not the production replica.
#[doc(hidden)]
pub fn copy_migrated_template_for_tests(
    descriptor: &StorageDescriptor,
) -> Result<bool, CoreStoreError> {
    copy_test_template(descriptor, TestTemplateMode::Default)
}

static TEST_STORES_SKIP_FLUSHES: AtomicBool = AtomicBool::new(false);

/// Whether this process opened a throwaway test store, so that its stores don't
/// wait for the disk. Always false in the released program.
pub(crate) fn test_stores_skip_flushes() -> bool {
    TEST_STORES_SKIP_FLUSHES.load(Ordering::Relaxed)
}

/// Turn off SQLite's flushes for every connection that this test process opens
/// from now on. Opening one store flushes 23 times, and on a slow disk a test
/// waits for them longer than it computes. Only a power failure could tell the
/// difference: what a killed process has written stays in the system's cache.
///
/// SQLite itself calls the hook at each open, because `cortexkit-store` writes the
/// store's owner into the file before it hands the connection to this crate. A test
/// of the flush settings opens its store with `AlfonsoCoreStore::open_cut_release`.
#[cfg(any(test, feature = "test-support"))]
fn skip_flushes_in_test_stores() {
    use rusqlite::{auto_extension, ffi};
    unsafe extern "C" fn skip_flushes(
        db: *mut ffi::sqlite3,
        message: *mut *mut std::ffi::c_char,
        _: *const ffi::sqlite3_api_routines,
    ) -> std::ffi::c_int {
        // The setting reads the file, which a plain open doesn't. A damaged or locked
        // file must fail where the test expects it, so forget the error here. SQLite
        // would report it as the open's result; an empty statement clears it.
        let code = auto_extension::init_auto_extension(db, message, |connection| {
            let _ = connection.pragma_update(None, "synchronous", "OFF");
            Ok(())
        });
        ffi::sqlite3_exec(
            db,
            c"".as_ptr(),
            None,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
        );
        code
    }
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        // SAFETY: the hook opens and closes no connection and changes no hooks.
        unsafe { auto_extension::register_auto_extension(skip_flushes) }
            .expect("turn off SQLite's flushes for test stores");
        TEST_STORES_SKIP_FLUSHES.store(true, Ordering::Relaxed);
    });
}

fn copy_test_template(
    descriptor: &StorageDescriptor,
    mode: TestTemplateMode,
) -> Result<bool, CoreStoreError> {
    enable_test_ambient_root();
    #[cfg(any(test, feature = "test-support"))]
    skip_flushes_in_test_stores();
    let StorageBackend::Sqlite { path } = &descriptor.backend else {
        return Ok(false);
    };
    let target = std::path::Path::new(path);
    if target.exists() {
        return Ok(false);
    }
    let template = test_template_path(mode)
        .ok_or_else(|| CoreStoreError::new("cannot build migrated test-store template".into()))?;
    if let Some(parent) = target.parent() {
        std::fs::create_dir_all(parent).map_err(|e| CoreStoreError::new(e.to_string()))?;
    }
    let mut destination = match std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(target)
    {
        Ok(file) => file,
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => return Ok(false),
        Err(e) => return Err(CoreStoreError::new(e.to_string())),
    };
    let copied = std::fs::File::open(template)
        .and_then(|mut source| std::io::copy(&mut source, &mut destination));
    if let Err(error) = copied {
        drop(destination);
        let _ = std::fs::remove_file(target);
        return Err(CoreStoreError::new(error.to_string()));
    }
    Ok(true)
}

#[cfg(test)]
mod test_template;

mod test_scratch;
#[doc(hidden)]
pub use test_scratch::{
    scratch_root, set_fixture_modified, shared_scratch_root, ScratchDir, STABLE_BIN_DIR,
};

// Integration tests build dependencies without cfg(test). Opening a test store is an
// explicit, process-wide opt-in, so filesystem helpers in those dependencies can
// fence their defaults too, without changing HOME in parallel tests.
static TEST_AMBIENT_ROOT: std::sync::OnceLock<std::path::PathBuf> = std::sync::OnceLock::new();

#[doc(hidden)]
pub fn enable_test_ambient_root() -> &'static std::path::Path {
    TEST_AMBIENT_ROOT.get_or_init(scratch_root).as_path()
}

#[doc(hidden)]
pub fn test_ambient_root() -> Option<&'static std::path::Path> {
    if cfg!(test) {
        Some(enable_test_ambient_root())
    } else {
        TEST_AMBIENT_ROOT.get().map(std::path::PathBuf::as_path)
    }
}

fn test_template_path(mode: TestTemplateMode) -> Option<std::path::PathBuf> {
    use std::sync::OnceLock;
    static TEMPLATE: OnceLock<Option<std::path::PathBuf>> = OnceLock::new();
    static CUT_TEMPLATE: OnceLock<Option<std::path::PathBuf>> = OnceLock::new();
    let cached = match mode {
        TestTemplateMode::Default => &TEMPLATE,
        TestTemplateMode::CutRelease => &CUT_TEMPLATE,
    };
    cached
        .get_or_init(|| {
            let exe = std::env::current_exe().ok()?;
            let meta = std::fs::metadata(&exe).ok()?;
            let mtime = meta
                .modified()
                .ok()?
                .duration_since(std::time::UNIX_EPOCH)
                .ok()?
                .as_nanos();
            let key = format!("{}-{}-{}", exe.display(), meta.len(), mtime);
            let digest = {
                use std::hash::{Hash, Hasher};
                let mut hasher = std::collections::hash_map::DefaultHasher::new();
                key.hash(&mut hasher);
                if matches!(mode, TestTemplateMode::CutRelease) {
                    mode.hash(&mut hasher);
                }
                hasher.finish()
            };
            let dir =
                crate::test_scratch::shared_scratch_root().join("prefrontal-test-store-templates");
            std::fs::create_dir_all(&dir).ok()?;
            let template = dir.join(format!("{digest:016x}.db"));
            if template.exists() {
                return Some(template);
            }
            let scratch = dir.join(format!(
                "{digest:016x}-build-{}-{:?}.db",
                std::process::id(),
                std::thread::current().id()
            ));
            let _ = std::fs::remove_file(&scratch);
            let snapshot = scratch.with_extension("snapshot.db");
            let _ = std::fs::remove_file(&snapshot);
            let descriptor = dev_descriptor(
                &format!("test-template-{digest:016x}-{}", std::process::id()),
                scratch.to_string_lossy().into_owned(),
            );
            let built = match mode {
                TestTemplateMode::Default => AlfonsoCoreStore::open(&descriptor),
                TestTemplateMode::CutRelease => AlfonsoCoreStore::open_cut_release(&descriptor),
            }
            .ok()?;
            // The template must be indistinguishable from a never-opened
            // migrated file: the build's own open banks volatile open-time
            // counters (the board cleanup refusal row), and leaving them in
            // the template makes a copied store's FIRST open read as its
            // second. Reset open-scoped state before publishing.
            built
                .with_conn(|conn| {
                    conn.execute(
                        "UPDATE board_live_set_cleanup_state
                         SET refusal_count = 0, last_refusal = NULL
                         WHERE singleton = 1",
                        [],
                    )
                })
                .ok()?;
            // VACUUM INTO includes committed WAL pages in a standalone database.
            // No copier needs the builder's WAL or shared-memory sidecars.
            built
                .with_conn(|conn| {
                    conn.execute("VACUUM INTO ?1", [snapshot.to_string_lossy().as_ref()])
                })
                .ok()?;
            // The private snapshot has no other writers. Leave it unclaimed so
            // each copy records the owner from the test's own descriptor.
            Connection::open(&snapshot)
                .and_then(|conn| conn.execute("DELETE FROM cortexkit_owner", []))
                .ok()?;
            drop(built);
            let _ = std::fs::remove_file(&scratch);
            // Concurrent builders publish equivalent empty schemas; a rename
            // exposes only a complete snapshot to other test processes.
            std::fs::rename(&snapshot, &template).ok()?;
            Some(template)
        })
        .clone()
}

pub fn dev_descriptor(module_id: &str, sqlite_path: impl Into<String>) -> StorageDescriptor {
    StorageDescriptor {
        module_id: module_id.to_string(),
        storage_namespace: STORAGE_NAMESPACE.to_string(),
        isolation: Isolation::Module,
        backend: StorageBackend::Sqlite {
            path: sqlite_path.into(),
        },
    }
}

/// Descriptor for direct opens of the production store, outside the daemon's
/// configured storage handoff.
pub fn production_descriptor(sqlite_path: impl Into<String>) -> StorageDescriptor {
    dev_descriptor(PREFRONTAL_MODULE_ID, sqlite_path)
}

/// Open a disposable production-store copy without adopting a different owner.
#[doc(hidden)]
pub fn open_production_copy<T>(
    sqlite_path: impl Into<String>,
    open: impl FnOnce(&StorageDescriptor) -> Result<T, CoreStoreError>,
) -> Result<T, CoreStoreError> {
    open(&production_descriptor(sqlite_path)).map_err(|mut error| {
        if error.message.contains("database ownership mismatch:") {
            error
                .message
                .push_str("; take a fresh VACUUM INTO copy of the production store and retry");
        }
        error
    })
}

/// The single SQLite-backed store for ALL prefrontal-core domains. Opening acquires
/// the one single-writer lease and applies every domain's migration chain. The
/// module holds one `Arc<AlfonsoCoreStore>` and calls any domain's trait methods
/// on it (`WorkGraphStore`, later `PeerMessageStore`, ...).
enum CoreConnection {
    ReadWrite(foreign_keys::MigratingStore),
    ReadOnly(Mutex<Connection>),
}

enum WriterConnection<'a> {
    Writable(&'a mut Connection),
    ReadOnly(&'a Connection),
}

#[cfg(feature = "fault-seams")]
#[derive(Clone, Copy)]
struct ReadFault {
    authorize: unsafe extern "C" fn(
        *mut std::ffi::c_void,
        std::ffi::c_int,
        *const std::ffi::c_char,
        *const std::ffi::c_char,
        *const std::ffi::c_char,
        *const std::ffi::c_char,
    ) -> std::ffi::c_int,
    denied: &'static AtomicUsize,
}

#[cfg(feature = "fault-seams")]
struct ReadFaultGuard<'a>(&'a Connection, Option<ReadFault>);

#[cfg(feature = "fault-seams")]
impl Drop for ReadFaultGuard<'_> {
    fn drop(&mut self) {
        // A pooled connection must not retain a test's authorizer on its next loan,
        // even when the tested read fails or panics. Shared in-memory/breaker
        // connections must retain the writer-side fault until explicitly cleared.
        let (authorize, data) = match self.1 {
            Some(fault) => (
                Some(fault.authorize),
                fault.denied as *const _ as *mut std::ffi::c_void,
            ),
            None => (None, std::ptr::null_mut()),
        };
        unsafe { rusqlite::ffi::sqlite3_set_authorizer(self.0.handle(), authorize, data) };
    }
}

pub struct AlfonsoCoreStore {
    head_availability: head_availability::Availability,
    /// The store file's path, read once from the writer, so a later long read can
    /// open its own connection and a memory report can name its connections.
    /// Holds None for a store without a file (in memory).
    scan_path: std::sync::OnceLock<Option<String>>,
    runtime_read_only: AtomicBool,
    pub(crate) entorhinal_residence_current: AtomicBool,
    mail_assignments_current: AtomicBool,
    pending_mail_assignments: Mutex<HashMap<String, mail_notice::MailAssignment>>,
    automatic_work: Mutex<replaced_computer::AutomaticWork>,
    phone_rings: AtomicBool,
    follows_newest: runner_head::follow_newest::Open,
    #[cfg(feature = "test-support")]
    pub(crate) send_supervisor_v2_for_tests: AtomicBool,
    pub(crate) routing_reads_route_facts_from_stream: AtomicBool,
    hub_wake_deletions: Mutex<room_hub::HubWakeMemberships>,
    foreign_key_background: Mutex<Option<foreign_keys::BackgroundReport>>,
    scope_generation_leases: Mutex<HashMap<String, session_scope::ScopeGenerationLease>>,
    approval_observer: std::sync::RwLock<Option<approval_activity::ApprovalObserver>>,
    user_ask_observer: std::sync::RwLock<Option<user_ask_activity::UserAskObserver>>,
    /// Post-commit change feed; its hooks sit on the writer connection.
    change_feed: Arc<change_feed::ChangeFeed>,
    board_review_cache: Mutex<work_graph::BoardReviewCache>,
    import_feed: import_run::ImportFeed,
    background_passes: background_pass::BackgroundPasses,
    /// A stable read-only connection for SQLite's connection-local data_version.
    inbox_scheduler_revision_reader: Mutex<Option<Connection>>,
    inbox_readiness_cache: Mutex<Option<inbox::read_cache::RevisionReads>>,
    inbox_pending_cache: Mutex<inbox::read_cache::PendingReads>,
    inbox_account_gate: Arc<AtomicBool>,
    deferred_index_readiness: startup_indexes::Readiness,
    #[cfg(any(test, feature = "test-support"))]
    board_watch_owners_cache: Mutex<
        Option<(
            read_input_revisions::Revisions,
            Vec<(String, prefrontal_core::rooms::RoomIdentity)>,
        )>,
    >,
    /// Checked once by a reader; successful background preparation publishes true.
    consult_snapshot_index_readiness: Mutex<Option<bool>>,
    consult_read_cache: Mutex<consult::ConsultReadCache>,
    sidekick_progress_checkpoints: sidekick_progress::SidekickProgressCheckpoints,
    sidekick_journal_cursor: Mutex<Option<sidekick_journal_retention::SessionKey>>,
    sidekick_journal_indexes_ready: AtomicBool,
    /// Distinct for every store handle this process opens (see [`Self::instance_id`]).
    instance_id: u64,
    /// Per-op change journals for the replaying watches.
    journals: change_journal::Journals,
    store: CoreConnection,
    // Keep archive WAL ownership alive even while the reader-only rollout is idle.
    _archive_keeper: Option<Mutex<Connection>>,
    archive_sweep: Mutex<payload_archive::orphan_sweep::Sweep>,
    access_timing: access_timing::AccessTiming,
    #[cfg(feature = "test-support")]
    next_read_delay_ms: AtomicU64,
    /// When set, the one-shot read delay is taken only by a read running under
    /// exactly this store label. Background reads under other labels leave it
    /// for the read the test is timing.
    #[cfg(feature = "test-support")]
    next_read_delay_label: Mutex<Option<String>>,
    write_ledger_connection: Option<std::sync::Arc<write_ledger::WalState>>,
    write_ledger_gate: Mutex<()>,
    // Keep template snapshots and buffered events ordered ahead of the expiry
    // sweep while reconcile releases the SQLite writer between chunks.
    flow_template_lifecycle_gate: Mutex<()>,
    move_answers: Mutex<std::collections::BTreeMap<String, usize>>,
    catalog_selection: Mutex<Option<catalog_reconcile::Selections>>,
    catalog_projection: std::sync::RwLock<u64>,
    write_ledger_fold: Mutex<write_ledger::FoldState>,
    write_ledger_top: Mutex<String>,
    read_ledger: write_ledger::ReadLedger,
    retry_tracking_installed: AtomicBool,
    #[cfg(feature = "fault-seams")]
    read_fault: Mutex<Option<ReadFault>>,
    #[cfg(feature = "fault-seams")]
    fail_next_head_user_ask_activity_lookup: AtomicBool,
    #[cfg(test)]
    legacy_reads_for_measurement: AtomicBool,
    #[cfg(feature = "test-support")]
    connection_access_calls: AtomicUsize,
    #[cfg(feature = "test-support")]
    task_pause_read_calls: AtomicUsize,
    #[cfg(feature = "test-support")]
    task_recorded_plan_reads: AtomicUsize,
    #[cfg(feature = "test-support")]
    unsettled_context_reads: AtomicUsize,
    #[cfg(feature = "test-support")]
    ask_list_projected_rows: AtomicUsize,
    /// `pending_ask_watch_page` reads, for tests of the ask watch's reuse.
    #[cfg(feature = "test-support")]
    ask_watch_page_reads: AtomicUsize,
    #[cfg(feature = "test-support")]
    writer_access_calls: AtomicUsize,
    #[cfg(feature = "test-support")]
    partition_assessment_body_reads: AtomicUsize,
    #[cfg(feature = "test-support")]
    runner_head_plan_body_decodes: AtomicUsize,
    #[cfg(feature = "test-support")]
    runner_head_bundle_rows_read: AtomicUsize,
    /// Detected once at open. A live test cut publishes this only after commit,
    /// before releasing the shared connection lock; failed cuts leave it false.
    agent_identity_cut: AtomicBool,
    // Declared after the connection so its directory is removed only after SQLite closes.
    test_scratch: Option<Arc<ScratchDir>>,
    room_snapshot_cache: Mutex<HashMap<String, rooms::CachedRoomSnapshot>>,
    room_mention_warmup_after: Mutex<HashMap<&'static str, String>>,
    room_hub_link: Mutex<room_hub::RoomHubLink>,
    #[cfg(any(test, feature = "test-support"))]
    board_state_cache: Mutex<HashMap<rooms::BoardCacheKey, Arc<rooms::CachedBoardState>>>,
    agent_board_state_cache: rooms::board_agent_read::AgentBoardCache,
    board_notice_settings: std::sync::RwLock<Option<Arc<dyn Fn() -> i64 + Send + Sync>>>,
    /// One gate per board being rebuilt, so concurrent readers of that board
    /// share a single render instead of each building it.
    #[cfg(any(test, feature = "test-support"))]
    board_build_gates: Mutex<HashMap<rooms::BoardCacheKey, Arc<Mutex<()>>>>,
    /// Set while one caller re-subscribes dirty boards; others skip.
    board_subscription_rebuild: AtomicBool,
    /// Test-only pause inside a board render, to hold concurrent readers in
    /// the rebuild window.
    #[cfg(feature = "test-support")]
    board_build_delay_ms: AtomicU64,
    ask_revival_cursor: Mutex<Option<(i64, String)>>,
    /// Where the next page of open questions to parent sessions starts, by asking time and id.
    ask_reminder_cursor: Mutex<Option<(i64, String)>>,
    /// Where the next page of elapsed user vetoes starts, by asking time and row.
    user_veto_cursor: Mutex<Option<(i64, i64)>>,
    rollback_veto_reset_pending: AtomicBool,
    rollback_bus_rewinds_pending: AtomicBool,
    /// Where the next pages of cards that await the phones start, by opening time and row:
    /// those with a decision about their destination, then those without one.
    card_push_cursors: Mutex<[Option<(i64, i64)>; 2]>,
    stranded_repair_cursor: Mutex<Option<String>>,
    /// The last consult id the raw-attempt prune examined. The next pass starts
    /// after it, so consults that stay ineligible (an invalid usage summary)
    /// cannot fill every page forever. Cleared when a pass reaches the end.
    raw_attempt_prune_cursor: Mutex<Option<String>>,
    raw_attempt_diagnostics_at: Mutex<Option<i64>>,
    /// When this process last recorded each knowhow vector's use; see
    /// `knowhow_mark_used`.
    knowhow_use_stamps: knowhow_vectors::UseStamps,
    inbox_delivery_retention: inbox::delivery_retention::State,
    /// Which review-count indexes have been built; see `prepare_waiting_review_indexes`.
    waiting_review_indexes: work_waiting_indexes::State,
    waiting_review_counts: Mutex<Option<work_list::WaitingReviewCounts>>,
    /// The room unread-post index has been built; see `prepare_room_unread_index`.
    room_unread_index_built: AtomicBool,
    mason_anchor_index_built: AtomicBool,
    /// Where the stall-row prune's sweep resumes; see `prune_unowned_stall_rows`.
    owned_stall_retention: owned_execution_stall::StallRetentionCursor,
    /// Where the spent-row sweeps resume; see `spent_row_retention`.
    spent_row_retention: spent_row_retention::SpentRowCursors,
    delivery_scope_retention: delivery_scope_retention::Cursors,
    role_good_revision_retention: Mutex<role_good_revision_retention::Cursor>,
    runner_head_orphan_cursor: Mutex<runner_head_typed::orphan_sweep::Cursor>,
    /// For each runner head, the binding under which this process last saved
    /// its observation, and so attributed every run that observation names.
    /// See `record_runner_head_observation`.
    runner_head_attributed_bindings: runner_head::AttributedBindings,
    runner_head_compositions: runner_head::CompositionCache,
    entorhinal_revival_verdicts: entorhinal_session_sync::RevivalVerdicts,
    /// What the daemon said about this machine's id at registration. Decides
    /// whether `ensure_local_machine_binding` may create the local row and
    /// with which id (see `agent_registry::LocalMachineIdSource`).
    local_machine_id_source: Mutex<agent_registry::LocalMachineIdSource>,
    reconciliation_agents: Mutex<agent_registry_reconciliation::Snapshots>,
    room_snapshot_cache_clock: AtomicU64,
    /// Room snapshots folded from a room's whole control history by the
    /// observer and agent read paths (`load_events_for_read_snapshot`).
    room_read_full_event_loads: AtomicUsize,
    #[cfg(any(test, feature = "test-support"))]
    panel_round_history_reads: AtomicUsize,
    #[cfg(any(test, feature = "test-support"))]
    verdict_basis_reads: [AtomicUsize; 3],
    #[cfg(test)]
    room_get_room_body_json_parses: AtomicUsize,
    full_row_worktree_list_calls: AtomicUsize,
    pool_candidate_repo_list_calls: AtomicUsize,
    board_state_read_calls: AtomicUsize,
    fleet_board_waits: rooms::fleet_waits::Cache,
    board_work_scope_query_calls: AtomicUsize,
    board_work_scope_rows_read: AtomicUsize,
    /// Room event rows decoded by `get_room` (when it refolds a room's history),
    /// `room_event`, `list_room_events`, `list_room_events_in_seq_range` and
    /// `room_wake_events`. Tests use it to bound the database reads and JSON
    /// decoding performed by one room-post delivery check.
    room_event_rows_read: AtomicUsize,
    /// What the retained user inbox items named at the last delivery-pin
    /// sweep; see `releasable_attachment_pins`.
    retained_inbox_attachment_ids: attachments::RetainedInboxAttachmentIds,
    /// Where the walk over all attribution subjects stands; see
    /// `prune_scheduled_attribution_facts`.
    attribution_walk: Mutex<attribution::RetentionWalk>,
}

/// Refuse a store whose foreign keys do not hold, retaining the same bounded
/// offender listing for migration checks and the post-start reader check.
fn refuse_foreign_key_violations(conn: &rusqlite::Connection, stage: &str) -> rusqlite::Result<()> {
    foreign_keys::full_check(conn, stage)
}

fn refuse_store_ahead(
    namespace: &str,
    outcome: Result<MigrationOutcome, StoreError>,
) -> Result<MigrationOutcome, CoreStoreError> {
    let outcome = outcome.map_err(CoreStoreError::opening_domain)?;
    if outcome.store_ahead() {
        return Err(CoreStoreError::new(format!(
            "store_ahead: namespace {namespace} is at version {} but this binary's chain ends at {}; \
             this binary would serve a schema it cannot query (binary rollback or reset numbering); \
             deploy a binary carrying version {} or newer",
            outcome.recorded, outcome.chain_max, outcome.recorded
        )));
    }
    Ok(outcome)
}

impl AlfonsoCoreStore {
    /// Open from a resolved descriptor: bring the store to the schema
    /// baseline, run the migrations added after it, then the boot maintenance
    /// every open runs. See [`baseline`].
    ///
    /// Test and `test-support` builds also prepare the store for tests with
    /// [`test_agent_view::prepare`]: agents can be seeded by writing the
    /// `agent` view, and the identity replica counts as synced.
    pub fn open(descriptor: &StorageDescriptor) -> Result<Self, CoreStoreError> {
        let store = Self::open_cut_release(descriptor)?;
        #[cfg(any(test, feature = "test-support"))]
        store.with_conn(test_agent_view::prepare)?;
        Ok(store)
    }

    /// The production open, also exercised explicitly by rehearsals on store
    /// copies. No registry connection or network readiness is required.
    pub fn open_cut_release(descriptor: &StorageDescriptor) -> Result<Self, CoreStoreError> {
        Self::open_cut_release_for_program(descriptor, None)
    }

    pub fn open_cut_release_for_program(
        descriptor: &StorageDescriptor,
        program_version: Option<&str>,
    ) -> Result<Self, CoreStoreError> {
        Self::open_labelled(descriptor, false, program_version, None)
    }

    /// Open the copy that a restore brings to a new computer.
    pub(crate) fn open_restored_copy(
        descriptor: &StorageDescriptor,
        progress: Option<&restore_check::SqliteProgress>,
    ) -> Result<Self, CoreStoreError> {
        Self::open_labelled(descriptor, true, None, progress)
    }

    fn open_labelled(
        descriptor: &StorageDescriptor,
        restored_copy: bool,
        program_version: Option<&str>,
        progress: Option<&restore_check::SqliteProgress>,
    ) -> Result<Self, CoreStoreError> {
        prefrontal_core::write_ledger::with_store_label("boot.migrate", || {
            Self::open_domains_labelled(descriptor, restored_copy, program_version, progress)
        })
    }

    fn open_domains_labelled(
        descriptor: &StorageDescriptor,
        restored_copy: bool,
        program_version: Option<&str>,
        progress: Option<&restore_check::SqliteProgress>,
    ) -> Result<Self, CoreStoreError> {
        let now = now_ms();
        let store = foreign_keys::MigratingStore::for_open(
            open_sqlite(descriptor).map_err(CoreStoreError::opening)?,
        );
        if let Some(progress) = progress {
            store
                .with_conn_mut(|conn| restore_check::track(conn, progress))
                .map_err(CoreStoreError::backend)?;
        }
        // Keep synchronous=FULL so commits remain durable across an app crash
        // or kernel panic. On Apple, flush the drive cache in WAL maintenance
        // and explicit checkpoints, not at every commit.
        store
            .set_drive_cache_flush(DriveCacheFlush::CheckpointsOnly)
            .map_err(CoreStoreError::backend)?;
        size_statement_caches(&store)?;
        store
            .with_conn(presence_delivery::register_unknown)
            .map_err(CoreStoreError::opening_domain)?;
        // No older program ran on the computer that a restored copy comes to, so there is
        // none to go back to, as with a new store.
        let fresh = baseline::reconcile(&store)? || restored_copy;
        let write_ledger_connection = store
            .with_conn(|conn| {
                write_ledger::install(
                    conn,
                    prefrontal_core::write_ledger::registry().register_store(Some("boot.migrate")),
                )
            })
            .map_err(CoreStoreError::opening_domain)?;
        store
            .with_conn(bus_peer::register_functions)
            .map_err(CoreStoreError::opening_domain)?;
        baseline::migrate_after(&store, fresh, program_version)?;
        let quiet_window_probe = store
            .with_conn(wake_policy::probe_invalid_quiet_windows)
            .map_err(CoreStoreError::opening_domain)?;
        if let Some(warning) =
            wake_policy::quiet_window_validation_probe_warning(&quiet_window_probe)
        {
            eprintln!("[prefrontal-core-store] WARN: {warning}");
        }
        // Room delivery runs only from bus announcements. Re-announce every room
        // whose pending post obligations no announcement in the ROOM stream still
        // covers: those whose announcement expired from the stream while core
        // was down.
        let room_backfill = store
            .with_conn(|conn| {
                let tx = conn.unchecked_transaction()?;
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|elapsed| elapsed.as_millis() as i64)
                    .unwrap_or_default();
                let count = bus_outbox::backfill_room_announcements(&tx, now)?;
                bus_peer::backfill(&tx, now)?;
                tx.commit()?;
                Ok(count)
            })
            .map_err(CoreStoreError::opening_domain)?;
        if room_backfill > 0 {
            eprintln!(
                "[prefrontal-core-store] INFO: re-announced {room_backfill} room(s) with pending post obligations"
            );
        }
        store
            .with_conn(|conn| {
                let tx = board_generations::transaction(conn)?;
                read_input_revisions::install(&tx)?;
                board_generations::restore_rebuilt_input_triggers(&tx)?;
                board_generations::install_identity(&tx)?;
                if board_generations::rebuild_if_inconsistent(&tx)? {
                    eprintln!(
                        "[prefrontal-core-store] INFO: board-generation tables were empty or inconsistent; rebuilt them from their inputs"
                    );
                }
                board_generations::refresh(&tx)?;
                if wake_delivery::ensure_room_wake_read_revision(&tx)? {
                    eprintln!(
                        "[prefrontal-core-store] INFO: room-wake read revision was missing; re-seeded it"
                    );
                }
                tx.commit_input()
            })
            .map_err(CoreStoreError::opening_domain)?;
        store
            .with_conn(run_boot_freelist_reclaim)
            .map_err(CoreStoreError::opening_domain)?;
        let identity_cut = store
            .with_conn(agent_identity_replica::detect_cut_at_open)
            .map_err(CoreStoreError::opening_domain)?;
        // Keep the database identity and SQLite result code before with_conn
        // turns raw driver errors from either database into shared store errors.
        let mut archive_damage = None;
        let archive_keeper = store
            .with_conn(|conn| {
                payload_archive::initialize(conn).map_err(|(database, error)| {
                    archive_damage = startup_damage::StartupDamage::from_sqlite(database, &error);
                    error
                })
            })
            .map_err(|e| CoreStoreError {
                startup_damage: archive_damage,
                ..CoreStoreError::new(e.to_string())
            })?;
        store
            .with_conn(|conn| overwrite_deleted::enable(conn))
            .map_err(CoreStoreError::opening_domain)?;
        let mut core = Self::from_connection(CoreConnection::ReadWrite(store), identity_cut);
        core.with_conn(|conn| attribution::install_open_id(conn, core.change_feed.incarnation()))?;
        core._archive_keeper = archive_keeper.map(Mutex::new);
        core.write_ledger_connection = Some(write_ledger_connection);
        core.with_conn(|_| Ok(()))?;
        core.repair_room_residence_identities()?;
        work_graph::sweep_terminal_spec_graphs(&core)
            .map_err(|error| CoreStoreError::new(error.to_string()))?;
        // Boot recovery can write board inputs after the generation refresh.
        // Finish their subscriptions before serving reads.
        core.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            change_seq::install_identity(&tx)?;
            board_generations::refresh(&tx)?;
            change_seq::flush_board_changes(&tx, now)?;
            tx.commit()
        })?;
        core.with_conn(ownership::install_bindings)?;
        core.with_conn(board_generations::install_awaited_work)?;
        core.with_conn(attribution::jobs::install)?;
        core.with_conn(presence_delivery::install_triggers)?;
        core.with_conn(persona_source_content::register)?;
        core.with_conn(|conn| inbox::account_gate::register(conn, &core.inbox_account_gate))?;
        // A persisted observation cannot confirm the waits before this process reads Entorhinal.
        core.invalidate_waiting_modules()?;
        core.head_reader_restart(now_ms())?;
        // After every schema change of this open, so no later table rebuild
        // can drop these triggers while their tokens remain.
        core.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            read_input_revisions::install_late_inputs(&tx)?;
            tx.commit()
        })?;
        // Installed last: nothing can subscribe before open returns, so the
        // migration and boot writes above need no events.
        core.with_conn_mut(|conn| {
            #[cfg(any(test, feature = "test-support"))]
            board_generations::commit_guard::install(conn)?;
            core.change_feed
                .install(conn, &change_journal::feed_observed_tables())?;
            core.change_feed.install_worktree_launch_triggers(conn)
        })?;
        core.background_passes.watch(&core.change_feed);
        core.retry_tracking_installed.store(true, Ordering::Relaxed);
        if let CoreConnection::ReadWrite(store) = &core.store {
            store
                .with_conn(|conn| store.checks.check(conn, "open"))
                .map_err(CoreStoreError::backend)?;
        }
        Ok(core)
    }

    /// Open an existing SQLite store with SQLite's hard read-only flag. This arm
    /// deliberately applies no migrations or boot cleanup: callers use it only
    /// after the boot breaker has decided the current process must not write.
    pub fn open_read_only(descriptor: &StorageDescriptor) -> Result<Self, CoreStoreError> {
        let StorageBackend::Sqlite { path } = &descriptor.backend else {
            return Err(CoreStoreError::new(
                "read-only breaker mode requires a SQLite backend".to_string(),
            ));
        };
        let connection = Connection::open_with_flags(
            path,
            // With SQLite's own mutex, so that `connection_memory` can read it.
            OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .map_err(startup_damage::read_only_error)?;
        statement_cache::configure_statement_cache(&connection)
            .map_err(|error| CoreStoreError::new(error.to_string()))?;
        let identity_cut = agent_identity_replica::detect_cut_at_open(&connection)
            .map_err(startup_damage::read_only_error)?;
        match payload_archive::check_sample(&connection, 8) {
            Ok(errors) => {
                for error in errors {
                    tracing::error!(%error,"archive_integrity_sample_failed");
                }
            }
            Err(error) => tracing::warn!(%error,"archive_integrity_sample_unavailable"),
        }
        let archive_keeper = match payload_archive::open_read_keeper(&connection) {
            Ok(keeper) => keeper,
            Err(error) => {
                tracing::warn!(%error, "archive file can't be opened in read-only mode, so reads of rows moved into it will fail");
                None
            }
        };
        let mut core = Self::from_connection(
            CoreConnection::ReadOnly(Mutex::new(connection)),
            identity_cut,
        );
        core._archive_keeper = archive_keeper.map(Mutex::new);
        Ok(core)
    }

    /// Open a disposable copy of a live store with the normal writer and pooled
    /// readers but without migrations, boot cleanup or the board-subscription
    /// refresh, so timing runs can use a copy made by a newer binary whose
    /// schema this build would refuse to migrate. Test support only: the caller
    /// must own the file, and nothing checks that this build can query it.
    #[cfg(feature = "test-support")]
    #[doc(hidden)]
    pub fn open_store_copy_unmigrated_for_timing(
        descriptor: &StorageDescriptor,
    ) -> Result<Self, CoreStoreError> {
        let sqlite = cortexkit_store::open_sqlite(descriptor)
            .map_err(|e| CoreStoreError::new(e.to_string()))?;
        size_statement_caches(&sqlite)?;
        let cut = sqlite
            .with_conn(agent_identity_replica::detect_cut_at_open)
            .map_err(|e| CoreStoreError::new(e.to_string()))?;
        Ok(Self::from_connection(
            CoreConnection::ReadWrite(sqlite.into()),
            cut,
        ))
    }

    fn from_connection(store: CoreConnection, identity_cut: bool) -> Self {
        let scan_path = connection_memory::file_of(&store).into();
        Self {
            head_availability: Default::default(),
            runtime_read_only: AtomicBool::new(false),
            entorhinal_residence_current: AtomicBool::new(false),
            mail_assignments_current: AtomicBool::new(false),
            pending_mail_assignments: Mutex::new(HashMap::new()),
            automatic_work: Mutex::default(),
            phone_rings: AtomicBool::new(false),
            follows_newest: Default::default(),
            #[cfg(feature = "test-support")]
            send_supervisor_v2_for_tests: AtomicBool::new(false),
            routing_reads_route_facts_from_stream: AtomicBool::new(false),
            hub_wake_deletions: Mutex::default(),
            foreign_key_background: Mutex::new(None),
            scope_generation_leases: Mutex::default(),
            approval_observer: Default::default(),
            user_ask_observer: Default::default(),
            change_feed: Arc::new(change_feed::ChangeFeed::new()),
            board_review_cache: Mutex::default(),
            import_feed: Default::default(),
            background_passes: Default::default(),
            inbox_scheduler_revision_reader: Mutex::new(None),
            inbox_readiness_cache: Mutex::new(None),
            inbox_pending_cache: Mutex::default(),
            inbox_account_gate: Arc::default(),
            deferred_index_readiness: Default::default(),
            #[cfg(any(test, feature = "test-support"))]
            board_watch_owners_cache: Mutex::new(None),
            consult_snapshot_index_readiness: Mutex::new(None),
            consult_read_cache: Default::default(),
            sidekick_progress_checkpoints: Default::default(),
            sidekick_journal_cursor: Default::default(),
            sidekick_journal_indexes_ready: Default::default(),
            instance_id: {
                static NEXT: AtomicU64 = AtomicU64::new(1);
                NEXT.fetch_add(1, Ordering::Relaxed)
            },
            journals: Default::default(),
            store,
            _archive_keeper: None,
            archive_sweep: Default::default(),
            access_timing: Default::default(),
            #[cfg(feature = "test-support")]
            next_read_delay_ms: AtomicU64::new(0),
            #[cfg(feature = "test-support")]
            next_read_delay_label: Mutex::new(None),
            write_ledger_connection: None,
            write_ledger_gate: Mutex::new(()),
            flow_template_lifecycle_gate: Mutex::new(()),
            move_answers: Mutex::new(std::collections::BTreeMap::new()),
            catalog_selection: Mutex::new(None),
            catalog_projection: std::sync::RwLock::new(0),
            write_ledger_fold: Mutex::new(write_ledger::FoldState::default()),
            write_ledger_top: Mutex::new(String::new()),
            read_ledger: write_ledger::ReadLedger::default(),
            retry_tracking_installed: AtomicBool::new(false),
            #[cfg(feature = "fault-seams")]
            read_fault: Mutex::new(None),
            #[cfg(feature = "fault-seams")]
            fail_next_head_user_ask_activity_lookup: AtomicBool::new(false),
            #[cfg(test)]
            legacy_reads_for_measurement: AtomicBool::new(false),
            #[cfg(feature = "test-support")]
            connection_access_calls: AtomicUsize::new(0),
            #[cfg(feature = "test-support")]
            task_pause_read_calls: AtomicUsize::new(0),
            #[cfg(feature = "test-support")]
            task_recorded_plan_reads: AtomicUsize::new(0),
            #[cfg(feature = "test-support")]
            unsettled_context_reads: AtomicUsize::new(0),
            #[cfg(feature = "test-support")]
            ask_list_projected_rows: AtomicUsize::new(0),
            #[cfg(feature = "test-support")]
            ask_watch_page_reads: AtomicUsize::new(0),
            #[cfg(feature = "test-support")]
            writer_access_calls: AtomicUsize::new(0),
            #[cfg(feature = "test-support")]
            partition_assessment_body_reads: AtomicUsize::new(0),
            #[cfg(feature = "test-support")]
            runner_head_plan_body_decodes: AtomicUsize::new(0),
            #[cfg(feature = "test-support")]
            runner_head_bundle_rows_read: AtomicUsize::new(0),
            agent_identity_cut: AtomicBool::new(identity_cut),
            scan_path,
            test_scratch: None,
            room_snapshot_cache: Mutex::new(HashMap::new()),
            room_mention_warmup_after: Mutex::new(HashMap::new()),
            room_hub_link: Mutex::new(room_hub::RoomHubLink::Starting),
            #[cfg(any(test, feature = "test-support"))]
            board_state_cache: Mutex::new(HashMap::new()),
            agent_board_state_cache: Default::default(),
            board_notice_settings: std::sync::RwLock::new(None),
            #[cfg(any(test, feature = "test-support"))]
            board_build_gates: Mutex::new(HashMap::new()),
            board_subscription_rebuild: AtomicBool::new(false),
            #[cfg(feature = "test-support")]
            board_build_delay_ms: AtomicU64::new(0),
            ask_revival_cursor: Mutex::new(None),
            ask_reminder_cursor: Mutex::new(None),
            user_veto_cursor: Mutex::new(None),
            rollback_veto_reset_pending: AtomicBool::new(false),
            rollback_bus_rewinds_pending: AtomicBool::new(false),
            card_push_cursors: Mutex::new([None; 2]),
            stranded_repair_cursor: Mutex::new(None),
            raw_attempt_prune_cursor: Mutex::new(None),
            raw_attempt_diagnostics_at: Mutex::new(None),
            knowhow_use_stamps: Default::default(),
            inbox_delivery_retention: Default::default(),
            waiting_review_indexes: Default::default(),
            waiting_review_counts: Default::default(),
            room_unread_index_built: AtomicBool::new(false),
            mason_anchor_index_built: AtomicBool::new(false),
            owned_stall_retention: Default::default(),
            spent_row_retention: Default::default(),
            delivery_scope_retention: Default::default(),
            role_good_revision_retention: Default::default(),
            runner_head_orphan_cursor: Default::default(),
            runner_head_attributed_bindings: Default::default(),
            runner_head_compositions: Default::default(),
            entorhinal_revival_verdicts: Default::default(),
            local_machine_id_source: Mutex::new(agent_registry::LocalMachineIdSource::Unregistered),
            reconciliation_agents: Mutex::default(),
            room_snapshot_cache_clock: AtomicU64::new(0),
            room_read_full_event_loads: AtomicUsize::new(0),
            #[cfg(any(test, feature = "test-support"))]
            panel_round_history_reads: AtomicUsize::new(0),
            #[cfg(any(test, feature = "test-support"))]
            verdict_basis_reads: Default::default(),
            #[cfg(test)]
            room_get_room_body_json_parses: AtomicUsize::new(0),
            full_row_worktree_list_calls: AtomicUsize::new(0),
            pool_candidate_repo_list_calls: AtomicUsize::new(0),
            board_state_read_calls: AtomicUsize::new(0),
            fleet_board_waits: Default::default(),
            board_work_scope_query_calls: AtomicUsize::new(0),
            board_work_scope_rows_read: AtomicUsize::new(0),
            room_event_rows_read: AtomicUsize::new(0),
            retained_inbox_attachment_ids: Default::default(),
            attribution_walk: Mutex::default(),
        }
    }

    /// Keep a test fixture directory alive for exactly as long as this store.
    #[doc(hidden)]
    pub fn with_test_scratch(mut self, dir: impl Into<Arc<ScratchDir>>) -> Self {
        enable_test_ambient_root();
        self.test_scratch = Some(dir.into());
        self
    }

    #[doc(hidden)]
    pub fn test_scratch_guard(&self) -> Option<Arc<ScratchDir>> {
        self.test_scratch.clone()
    }

    /// The post-commit change feed for this store. A read-only (breaker)
    /// store has no writer, so its feed never publishes.
    pub fn change_feed(&self) -> &Arc<change_feed::ChangeFeed> {
        &self.change_feed
    }

    /// Drain the shared writer before enabling runtime read-only mode. SQLite
    /// then rejects mutations even in legacy callbacks that still share it for reads.
    pub fn enter_read_only(&self) -> Result<(), CoreStoreError> {
        let _writer = self.write_ledger_gate.lock().unwrap();
        self.runtime_read_only.store(true, Ordering::Release);
        if let CoreConnection::ReadWrite(store) = &self.store {
            store
                .with_conn(|conn| conn.pragma_update(None, "query_only", true))
                .map_err(CoreStoreError::backend)?;
        }
        Ok(())
    }

    /// A number no other store handle opened by this process shares. A memo kept
    /// outside the store keys on it, so what it remembers about one store is never
    /// applied to another, such as a store reopened at the same path.
    pub fn instance_id(&self) -> u64 {
        self.instance_id
    }

    pub fn is_read_only(&self) -> bool {
        matches!(self.store, CoreConnection::ReadOnly(_))
            || self.runtime_read_only.load(Ordering::Acquire)
    }

    /// Seed retained harness data for tests of readers and board triggers.
    #[cfg(any(test, feature = "test-support"))]
    pub fn seed_harness_session_for_test(
        &self,
        session_id: &str,
        directory: &str,
        machine_id: &str,
    ) {
        self.with_conn(|conn| {
            let tx = board_generations::transaction(conn)?;
            tx.execute(
                "INSERT INTO harness_instance
                   (instance_id, harness, adapter_class, ownership, machine_id, work_directory,
                    session_id, session_directory_ref, desired_state, observed_state, generation,
                    created_at_ms, updated_at_ms)
                 VALUES (?1, 'opencode', 'tcp_server', 'attached', ?2, ?3, ?4, ?3,
                         'stopped', 'stopped', 0, 1000, 1000)",
                rusqlite::params![
                    format!("host-{session_id}"),
                    machine_id,
                    directory,
                    session_id
                ],
            )?;
            tx.commit_input()
        })
        .unwrap();
    }

    /// Call inside the store connection callback when choosing a write path.
    /// Compatibility views make reader SQL independent of this mode.
    pub fn is_agent_identity_cut(&self) -> bool {
        self.agent_identity_cut.load(Ordering::Acquire)
    }

    /// Count connection acquisitions through both reader and writer accessors.
    /// For a read-only operation this measures store reads, not SQL statements.
    #[cfg(feature = "test-support")]
    pub fn connection_access_call_count(&self) -> usize {
        self.connection_access_calls.load(Ordering::Relaxed)
    }

    #[cfg(feature = "test-support")]
    pub fn task_pause_read_count(&self) -> usize {
        self.task_pause_read_calls.load(Ordering::Relaxed)
    }

    /// Whether the current thread owns a writer, using the real holder guards.
    #[cfg(feature = "test-support")]
    pub fn writer_is_held_for_test(&self) -> bool {
        access_timing::AccessTiming::writer_is_held()
    }

    /// Writer connection entries, including closures that only read. A zero
    /// delta proves a scope pass cannot have opened a write transaction.
    #[cfg(feature = "test-support")]
    pub fn writer_access_call_count(&self) -> usize {
        self.writer_access_calls.load(Ordering::Relaxed)
    }

    #[cfg(feature = "test-support")]
    pub fn partition_assessment_body_read_count(&self) -> usize {
        self.partition_assessment_body_reads.load(Ordering::Relaxed)
    }

    /// How many times this handle loaded every column of an unreclaimed worktree task.
    pub fn full_row_worktree_list_call_count(&self) -> usize {
        self.full_row_worktree_list_calls.load(Ordering::Relaxed)
    }

    /// Reset the worktree list counters so a later tick can prove it made no full-row reads.
    pub fn reset_worktree_list_call_counts(&self) {
        self.full_row_worktree_list_calls
            .store(0, Ordering::Relaxed);
        self.pool_candidate_repo_list_calls
            .store(0, Ordering::Relaxed);
    }

    /// Pause every board render for `ms` milliseconds (0 disables), so a test
    /// can hold concurrent readers inside the rebuild window.
    #[cfg(feature = "test-support")]
    pub fn set_board_build_delay_for_test(&self, ms: u64) {
        self.board_build_delay_ms.store(ms, Ordering::Relaxed);
    }

    #[doc(hidden)]
    pub fn board_state_read_call_count(&self) -> usize {
        self.board_state_read_calls.load(Ordering::Relaxed)
    }

    #[doc(hidden)]
    pub fn board_work_scope_query_count(&self) -> usize {
        self.board_work_scope_query_calls.load(Ordering::Relaxed)
    }

    #[doc(hidden)]
    pub fn board_work_scope_rows_read(&self) -> usize {
        self.board_work_scope_rows_read.load(Ordering::Relaxed)
    }

    #[doc(hidden)]
    pub fn room_event_rows_read(&self) -> usize {
        self.room_event_rows_read.load(Ordering::Relaxed)
    }

    /// How many room snapshots this store has folded from a room's whole
    /// control history for a read, so tests can tell which reads fold one.
    #[doc(hidden)]
    pub fn room_snapshot_history_folds(&self) -> usize {
        self.room_read_full_event_loads.load(Ordering::Relaxed)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn panel_round_history_reads_for_test(&self) -> usize {
        self.panel_round_history_reads.load(Ordering::Relaxed)
    }

    /// Counts watermark lookups, status projections, and full evidence package reads.
    #[cfg(any(test, feature = "test-support"))]
    pub fn verdict_basis_reads_for_test(&self) -> [usize; 3] {
        std::array::from_fn(|i| self.verdict_basis_reads[i].load(Ordering::Relaxed))
    }

    #[doc(hidden)]
    pub fn reset_room_event_rows_read(&self) {
        self.room_event_rows_read.store(0, Ordering::Relaxed);
    }

    fn count_room_event_rows_read(&self, rows: usize) {
        self.room_event_rows_read.fetch_add(rows, Ordering::Relaxed);
    }

    /// The single-writer fence epoch for this open.
    pub fn epoch(&self) -> u64 {
        match &self.store {
            CoreConnection::ReadWrite(store) => store.epoch(),
            CoreConnection::ReadOnly(_) => 0,
        }
    }

    /// Run the fleet-wide board live-set cleanup after migrations have installed its projection and cleanup marker, using safety checks to prevent retirement when the filter is invalid.
    #[cfg(any(test, feature = "test-support"))]
    pub fn run_board_live_set_cleanup(&self) -> Result<BoardLiveSetCleanupReport, CoreStoreError> {
        self.with_conn(rooms::run_board_live_set_cleanup)
            .map_err(|error| CoreStoreError::new(error.to_string()))
    }

    /// Retire the live blocks of at most `limit` board rooms whose owning
    /// session is gone and whose newest write is older than `idle_cutoff_ms`.
    /// Retirement appends events through the board retirement path; no room,
    /// event, or projection row is deleted.
    #[cfg(any(test, feature = "test-support"))]
    pub fn retire_dead_session_boards(
        &self,
        now: i64,
        idle_cutoff_ms: i64,
        limit: usize,
    ) -> Result<Vec<DeadSessionBoardRetirement>, CoreStoreError> {
        // Empty maintenance sweeps must not hold the writer while inspecting
        // board history. A nonempty sweep still rechecks age and live owners
        // inside its retirement transaction before appending any events.
        if limit == 0
            || !self
                .with_read(|conn| rooms::has_dead_session_board_candidates(conn, idle_cutoff_ms))?
        {
            return Ok(Vec::new());
        }
        self.with_conn(|conn| rooms::retire_dead_session_boards(conn, now, idle_cutoff_ms, limit))
    }

    /// Rebuild the SQLite file during an operator-approved maintenance window.
    pub fn vacuum(&self) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| conn.execute_batch("VACUUM"))
    }

    /// Fault seam for dependent crates' tests: every use of the named SQL
    /// function on this connection is refused by SQLite's authorizer, so a read
    /// that aggregates (`count`) fails while inserts and updates keep working.
    /// The counter records how many refusals fired, so a test can prove the
    /// fault was reached rather than bypassed. Cleared by `clear_sql_fault`.
    #[cfg(feature = "fault-seams")]
    pub fn deny_sql_function(
        &self,
        function: &'static str,
        denied: &'static std::sync::atomic::AtomicUsize,
    ) {
        use std::sync::atomic::{AtomicPtr, Ordering};
        static DENIED_FUNCTION: AtomicPtr<u8> = AtomicPtr::new(std::ptr::null_mut());
        DENIED_FUNCTION.store(function.as_ptr() as *mut u8, Ordering::SeqCst);
        static DENIED_LEN: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        DENIED_LEN.store(function.len(), Ordering::SeqCst);
        unsafe extern "C" fn authorize(
            data: *mut std::ffi::c_void,
            action: std::ffi::c_int,
            _first: *const std::ffi::c_char,
            second: *const std::ffi::c_char,
            _db: *const std::ffi::c_char,
            _source: *const std::ffi::c_char,
        ) -> std::ffi::c_int {
            if action == rusqlite::ffi::SQLITE_FUNCTION && !second.is_null() {
                let wanted = unsafe {
                    std::slice::from_raw_parts(
                        DENIED_FUNCTION.load(Ordering::SeqCst) as *const u8,
                        DENIED_LEN.load(Ordering::SeqCst),
                    )
                };
                let name = unsafe { std::ffi::CStr::from_ptr(second) }.to_bytes();
                if name.eq_ignore_ascii_case(wanted) {
                    unsafe { &*(data as *const std::sync::atomic::AtomicUsize) }
                        .fetch_add(1, Ordering::SeqCst);
                    return rusqlite::ffi::SQLITE_DENY;
                }
            }
            rusqlite::ffi::SQLITE_OK
        }
        self.with_conn(|conn| {
            let rc = unsafe {
                rusqlite::ffi::sqlite3_set_authorizer(
                    conn.handle(),
                    Some(authorize),
                    denied as *const _ as *mut std::ffi::c_void,
                )
            };
            assert_eq!(rc, rusqlite::ffi::SQLITE_OK, "sqlite3_set_authorizer");
            Ok(())
        })
        .expect("install the fault authorizer");
        *self.read_fault.lock().unwrap() = Some(ReadFault { authorize, denied });
    }

    /// Fault seam for reads that do not call an SQL function. Every read of the
    /// named table is refused for top-level reads while trigger reads and writes remain available.
    /// The counter proves that the consumer reached the intended read.
    #[cfg(feature = "fault-seams")]
    pub fn deny_sql_table_read(
        &self,
        table: &'static str,
        denied: &'static std::sync::atomic::AtomicUsize,
    ) {
        self.install_sql_table_read_fault(table, denied, true);
    }

    #[cfg(feature = "fault-seams")]
    pub fn deny_sql_table_read_in_readers(
        &self,
        table: &'static str,
        denied: &'static std::sync::atomic::AtomicUsize,
    ) {
        self.install_sql_table_read_fault(table, denied, false);
    }

    #[cfg(feature = "fault-seams")]
    fn install_sql_table_read_fault(
        &self,
        table: &'static str,
        denied: &'static std::sync::atomic::AtomicUsize,
        include_writer: bool,
    ) {
        use std::sync::atomic::{AtomicPtr, Ordering};
        static DENIED_TABLE: AtomicPtr<u8> = AtomicPtr::new(std::ptr::null_mut());
        DENIED_TABLE.store(table.as_ptr() as *mut u8, Ordering::SeqCst);
        static DENIED_LEN: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        DENIED_LEN.store(table.len(), Ordering::SeqCst);
        unsafe extern "C" fn authorize(
            data: *mut std::ffi::c_void,
            action: std::ffi::c_int,
            first: *const std::ffi::c_char,
            _second: *const std::ffi::c_char,
            _db: *const std::ffi::c_char,
            source: *const std::ffi::c_char,
        ) -> std::ffi::c_int {
            if action == rusqlite::ffi::SQLITE_READ && source.is_null() && !first.is_null() {
                let wanted = unsafe {
                    std::slice::from_raw_parts(
                        DENIED_TABLE.load(Ordering::SeqCst) as *const u8,
                        DENIED_LEN.load(Ordering::SeqCst),
                    )
                };
                let name = unsafe { std::ffi::CStr::from_ptr(first) }.to_bytes();
                if name.eq_ignore_ascii_case(wanted) {
                    unsafe { &*(data as *const std::sync::atomic::AtomicUsize) }
                        .fetch_add(1, Ordering::SeqCst);
                    return rusqlite::ffi::SQLITE_DENY;
                }
            }
            rusqlite::ffi::SQLITE_OK
        }
        if include_writer {
            self.with_conn(|conn| {
                let rc = unsafe {
                    rusqlite::ffi::sqlite3_set_authorizer(
                        conn.handle(),
                        Some(authorize),
                        denied as *const _ as *mut std::ffi::c_void,
                    )
                };
                assert_eq!(rc, rusqlite::ffi::SQLITE_OK, "sqlite3_set_authorizer");
                Ok(())
            })
            .expect("install the table-read fault authorizer");
        }
        *self.read_fault.lock().unwrap() = Some(ReadFault { authorize, denied });
    }

    /// Detects a direct read of retained run JSON in the task row.
    #[cfg(feature = "fault-seams")]
    pub fn deny_task_run_payload_read(&self, denied: &'static std::sync::atomic::AtomicUsize) {
        unsafe extern "C" fn authorize(
            data: *mut std::ffi::c_void,
            action: std::ffi::c_int,
            table: *const std::ffi::c_char,
            column: *const std::ffi::c_char,
            _db: *const std::ffi::c_char,
            source: *const std::ffi::c_char,
        ) -> std::ffi::c_int {
            if action == rusqlite::ffi::SQLITE_READ
                && source.is_null()
                && !table.is_null()
                && !column.is_null()
                && unsafe { std::ffi::CStr::from_ptr(table) }.to_bytes() == b"manager_task"
                && unsafe { std::ffi::CStr::from_ptr(column) }.to_bytes() == b"substrate_run_json"
            {
                unsafe { &*data.cast::<std::sync::atomic::AtomicUsize>() }
                    .fetch_add(1, Ordering::SeqCst);
                return rusqlite::ffi::SQLITE_DENY;
            }
            rusqlite::ffi::SQLITE_OK
        }
        *self.read_fault.lock().unwrap() = Some(ReadFault { authorize, denied });
    }

    /// Removes the authorizer installed by a SQL fault seam.
    #[cfg(feature = "fault-seams")]
    pub fn clear_sql_fault(&self) {
        self.with_conn(|conn| {
            let rc = unsafe {
                rusqlite::ffi::sqlite3_set_authorizer(conn.handle(), None, std::ptr::null_mut())
            };
            assert_eq!(rc, rusqlite::ffi::SQLITE_OK, "sqlite3_set_authorizer");
            Ok(())
        })
        .expect("clear the fault authorizer");
        *self.read_fault.lock().unwrap() = None;
    }

    /// A read-only connection of its own to the store file, for a long read
    /// that must not hold one of the pooled readers. None when the store has no
    /// file path. A SQL fault seam installed for pooled reads applies to this
    /// connection too, so tests can fail its reads the same way.
    pub(crate) fn open_scan_connection(&self) -> Result<Option<Connection>, CoreStoreError> {
        let path = match self.scan_path.get() {
            Some(path) => path.clone(),
            None => {
                let path =
                    self.with_read(|c| Ok(c.path().filter(|p| !p.is_empty()).map(str::to_owned)))?;
                self.scan_path.get_or_init(|| path).clone()
            }
        };
        let Some(path) = path else {
            return Ok(None);
        };
        let conn = Connection::open_with_flags(
            path,
            // With SQLite's own mutex, so that `connection_memory` can read it.
            OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .map_err(breaker_read_error)?;
        connection_memory::register(&conn).map_err(breaker_read_error)?;
        #[cfg(feature = "fault-seams")]
        if let Some(fault) = *self.read_fault.lock().unwrap() {
            let rc = unsafe {
                rusqlite::ffi::sqlite3_set_authorizer(
                    conn.handle(),
                    Some(fault.authorize),
                    fault.denied as *const _ as *mut std::ffi::c_void,
                )
            };
            assert_eq!(rc, rusqlite::ffi::SQLITE_OK, "sqlite3_set_authorizer");
        }
        Ok(Some(conn))
    }

    /// Pure reads use one committed snapshot without taking the writer mutex.
    /// Keep mutations, caches and reads of uncommitted writes on `with_conn`;
    /// do not start another transaction inside this closure.
    pub(crate) fn with_read<T, F: FnOnce(&Connection) -> rusqlite::Result<T>>(
        &self,
        f: F,
    ) -> Result<T, CoreStoreError> {
        #[cfg(feature = "test-support")]
        self.connection_access_calls.fetch_add(1, Ordering::Relaxed);
        #[cfg(test)]
        if self.legacy_reads_for_measurement.load(Ordering::Relaxed) {
            return self.with_conn(f);
        }
        let mut timing = self
            .access_timing
            .start::<F>(access_timing::AccessKind::Read);
        #[cfg(feature = "test-support")]
        let f = |conn: &Connection| {
            let delay = {
                let label = self
                    .next_read_delay_label
                    .lock()
                    .expect("read delay label poisoned");
                match label.as_deref() {
                    Some(wanted)
                        if prefrontal_core::write_ledger::current_store_label().as_deref()
                            != Some(wanted) =>
                    {
                        0
                    }
                    _ => self.next_read_delay_ms.swap(0, Ordering::Relaxed),
                }
            };
            if delay != 0 {
                std::thread::sleep(std::time::Duration::from_millis(delay));
            }
            f(conn)
        };
        #[cfg(feature = "fault-seams")]
        let f = |conn: &Connection| {
            let fault = *self.read_fault.lock().unwrap();
            let _guard = fault.map(|fault| {
                let rc = unsafe {
                    rusqlite::ffi::sqlite3_set_authorizer(
                        conn.handle(),
                        Some(fault.authorize),
                        fault.denied as *const _ as *mut std::ffi::c_void,
                    )
                };
                assert_eq!(rc, rusqlite::ffi::SQLITE_OK, "sqlite3_set_authorizer");
                let shared_connection = matches!(&self.store, CoreConnection::ReadOnly(_))
                    || unsafe {
                        rusqlite::ffi::sqlite3_db_readonly(conn.handle(), b"main\0".as_ptr().cast())
                    } == 0;
                ReadFaultGuard(conn, shared_connection.then_some(fault))
            });
            f(conn)
        };
        // A pooled reader can pin its snapshot before it calls this closure.
        let ready = self.deferred_index_readiness.load();
        let f = |conn: &Connection| {
            // SAFETY: the borrowed connection is live for the scope of the call.
            let handle = unsafe { conn.handle() };
            self.deferred_index_readiness
                .in_snapshot(handle, ready, || f(conn))
        };
        match &self.store {
            CoreConnection::ReadWrite(store) => {
                let mut closure_error = None;
                let mut entered = false;
                store
                    .with_read(|conn| {
                        let _held = timing.connection_acquired();
                        let _read = self.read_ledger.start::<F>(conn);
                        entered = true;
                        let result = f(conn);
                        closure_error = result
                            .as_ref()
                            .err()
                            .map(CoreStoreErrorKind::of_driver_error);
                        result
                    })
                    .map_err(|error| {
                        // Acquisition times out before the query-only transaction
                        // starts. Driver BUSY/LOCKED inside it cannot commit writes.
                        let pool_timeout = !entered
                            && matches!(&error,
                                cortexkit_store::StoreError::Backend(message)
                                if message.starts_with("sqlite read pool exhausted (")
                            );
                        let mut error = CoreStoreError::from_connection(error, closure_error);
                        error.read_pool_exhausted = pool_timeout;
                        error.retryable_busy = request::can_retry()
                            && (pool_timeout || closure_error == Some(CoreStoreErrorKind::Busy));
                        error
                    })
            }
            CoreConnection::ReadOnly(connection) => {
                let connection = connection
                    .lock()
                    .expect("read-only store connection poisoned");
                let _held = timing.connection_acquired();
                let read = || {
                    let _read = self.read_ledger.start::<F>(&connection);
                    let tx = connection.unchecked_transaction()?;
                    let out = f(&tx)?;
                    tx.commit()?;
                    Ok(out)
                };
                read().map_err(|error| {
                    let busy =
                        CoreStoreErrorKind::of_driver_error(&error) == CoreStoreErrorKind::Busy;
                    let mut error = breaker_read_error(error);
                    error.retryable_busy = busy && request::can_retry();
                    error
                })
            }
        }
    }

    /// Domain implementations share this connection. Healthy boots use the
    /// lease-guarded writer; breaker boots use the hard read-only connection.
    #[track_caller]
    pub(crate) fn with_conn<T, F: FnOnce(&Connection) -> rusqlite::Result<T>>(
        &self,
        f: F,
    ) -> Result<T, CoreStoreError> {
        self.with_conn_inner::<T, F, _>(|conn| match conn {
            WriterConnection::Writable(conn) => f(conn),
            WriterConnection::ReadOnly(conn) => f(conn),
        })
    }

    #[track_caller]
    pub(crate) fn with_conn_mut<T, F: FnOnce(&mut Connection) -> rusqlite::Result<T>>(
        &self,
        f: F,
    ) -> Result<T, CoreStoreError> {
        self.with_conn_inner::<T, F, _>(|conn| match conn {
            WriterConnection::Writable(conn) => f(conn),
            WriterConnection::ReadOnly(_) => Err(rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_READONLY),
                None,
            )),
        })
    }

    #[track_caller]
    fn with_conn_inner<T, Site, F: FnOnce(WriterConnection<'_>) -> rusqlite::Result<T>>(
        &self,
        f: F,
    ) -> Result<T, CoreStoreError> {
        #[cfg(feature = "test-support")]
        self.connection_access_calls.fetch_add(1, Ordering::Relaxed);
        #[cfg(feature = "test-support")]
        self.writer_access_calls.fetch_add(1, Ordering::Relaxed);
        let mut timing = self
            .access_timing
            .start::<Site>(access_timing::AccessKind::Write);
        let _writer = self.write_ledger_gate.lock().unwrap();
        let f = |conn: WriterConnection<'_>| {
            let connection = match &conn {
                WriterConnection::Writable(c) => &**c,
                WriterConnection::ReadOnly(c) => *c,
            };
            let ready = if connection.is_autocommit() {
                self.deferred_index_readiness.load()
            } else {
                0
            };
            // SAFETY: the connection is live and exclusively held for the call.
            let handle = unsafe { connection.handle() };
            self.deferred_index_readiness
                .in_snapshot(handle, ready, || f(conn))
        };
        match &self.store {
            CoreConnection::ReadWrite(store) => {
                let mut closure_error = None;
                let mut retryable_busy = false;
                let mut read_only_error = None;
                store
                    .with_conn_mut(|conn| {
                        let _held = timing.connection_acquired();
                        let _steps = slow_room_write::Hold::start();
                        if self.is_read_only() {
                            let _read = self.read_ledger.start::<Site>(conn);
                            let result = conn
                                .pragma_update(None, "query_only", true)
                                .and_then(|_| f(WriterConnection::ReadOnly(conn)));
                            return result.map_err(|error| {
                                read_only_error = Some(breaker_read_error(error));
                                rusqlite::Error::InvalidQuery
                            });
                        }
                        let first_writer = request::writer_entered();
                        let result = write_ledger::with_site::<Site, _>(|| {
                            f(WriterConnection::Writable(conn))
                        });
                        slow_room_write::step(slow_room_write::Step::Ledger);
                        closure_error = result
                            .as_ref()
                            .err()
                            .map(CoreStoreErrorKind::of_driver_error);
                        // Generic writer closures may commit and then fail. Only
                        // the first closure, with no commit requested and no open
                        // transaction left behind, proves nothing was committed.
                        let did_not_commit = first_writer
                            && self.retry_tracking_installed.load(Ordering::Relaxed)
                            && conn.is_autocommit()
                            && request::no_commit_requested();
                        retryable_busy =
                            did_not_commit && closure_error == Some(CoreStoreErrorKind::Busy);
                        // Several legacy queries still use the writer connection.
                        // A completed read or rollback must not look like a commit.
                        if did_not_commit {
                            request::first_writer_did_not_commit();
                        }
                        if let Some(state) = &self.write_ledger_connection {
                            write_ledger::sample(conn, state);
                        }
                        slow_room_write::step(slow_room_write::Step::Publish);
                        self.change_feed.publish_committed(conn);
                        result
                    })
                    .map_err(|error| {
                        let mut error = read_only_error.unwrap_or_else(|| {
                            CoreStoreError::from_connection(error, closure_error)
                        });
                        error.retryable_busy = retryable_busy;
                        error
                    })
            }
            CoreConnection::ReadOnly(connection) => {
                let connection = connection
                    .lock()
                    .expect("read-only store connection poisoned");
                let _held = timing.connection_acquired();
                let _steps = slow_room_write::Hold::start();
                request::writer_entered();
                let _read = self.read_ledger.start::<Site>(&connection);
                f(WriterConnection::ReadOnly(&connection)).map_err(breaker_read_error)
            }
        }
    }

    /// In-memory slow-access evidence; this never waits for a SQLite connection.
    pub fn slow_store_access(&self) -> Vec<access_timing::AccessSnapshot> {
        self.access_timing.findings()
    }

    #[cfg(feature = "test-support")]
    pub fn store_timing_call_count_for_test(&self, label: &str) -> u64 {
        self.access_timing.call_count(label)
    }

    /// Disabling slow-access collection also discards its existing measurements.
    #[cfg(feature = "test-support")]
    pub fn set_store_timing_enabled_for_test(&self, enabled: bool) {
        self.access_timing.set_enabled(enabled);
    }

    #[cfg(feature = "test-support")]
    pub fn set_next_store_read_delay_for_test(&self, ms: u64) {
        *self
            .next_read_delay_label
            .lock()
            .expect("read delay label poisoned") = None;
        self.next_read_delay_ms.store(ms, Ordering::Relaxed);
    }

    /// Delay only the next read made under exactly `label`, so concurrent
    /// background reads can't take the delay first.
    #[cfg(feature = "test-support")]
    pub fn set_next_store_read_delay_under_label_for_test(&self, label: &str, ms: u64) {
        *self
            .next_read_delay_label
            .lock()
            .expect("read delay label poisoned") = Some(label.to_owned());
        self.next_read_delay_ms.store(ms, Ordering::Relaxed);
    }

    #[cfg(test)]
    fn execute_sql_for_test(&self, sql: &str) -> Result<usize, CoreStoreError> {
        self.with_conn(|connection| connection.execute(sql, []))
    }
}

#[cfg(test)]
mod error_kind_tests {
    use super::*;

    fn store(scratch: &ScratchDir) -> AlfonsoCoreStore {
        let path = scratch.path().join("core.sqlite");
        open_migrated_for_tests(&dev_descriptor("error-kind", path.to_string_lossy())).unwrap()
    }

    #[test]
    fn store_busy_requires_a_first_writer_with_no_committed_changes() {
        let scratch = ScratchDir::new("store-busy-writer");
        let store = store(&scratch);
        request::tests::ready(request::scope(async {
            let error = store
                .with_conn::<(), _>(|conn| {
                    conn.execute_batch("CREATE TABLE busy_probe (value INTEGER)")?;
                    Err(rusqlite::Error::SqliteFailure(
                        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_BUSY),
                        None,
                    ))
                })
                .unwrap_err();
            // DDL commits without changing total_changes(). The commit hook
            // must disqualify a retry even within the first writer closure.
            assert!(CoreStoreError::retryable_busy_message(&error.to_string()).is_none());
        }));
    }

    #[test]
    fn store_busy_before_first_write_transaction_is_retryable() {
        let scratch = ScratchDir::new("store-busy-begin");
        let store = store(&scratch);
        let other = Connection::open(scratch.path().join("core.sqlite")).unwrap();
        other.execute_batch("BEGIN IMMEDIATE").unwrap();
        request::tests::ready(request::scope(async {
            let error = store
                .with_conn(|conn| {
                    conn.busy_timeout(std::time::Duration::from_millis(10))?;
                    let result = conn.execute_batch("BEGIN IMMEDIATE");
                    conn.busy_timeout(std::time::Duration::from_secs(5))?;
                    result
                })
                .unwrap_err();
            assert_eq!(error.kind(), CoreStoreErrorKind::Busy);
            let rendered = error.to_string();
            assert!(
                rendered.starts_with("prefrontal store: storage backend: [retryable-store-busy] ")
            );
            assert!(CoreStoreError::retryable_busy_message(&rendered).is_some());
            assert!(request::can_retry());
        }));
        other.execute_batch("ROLLBACK").unwrap();
    }

    #[test]
    fn store_busy_rolled_back_first_write_is_retryable() {
        let scratch = ScratchDir::new("store-busy-rollback");
        let store = store(&scratch);
        store
            .with_conn(|conn| conn.execute_batch("CREATE TABLE busy_rollback(value INTEGER)"))
            .unwrap();
        request::tests::ready(request::scope(async {
            let error = store
                .with_conn::<(), _>(|conn| {
                    let tx = conn.unchecked_transaction()?;
                    tx.execute("INSERT INTO busy_rollback VALUES(1)", [])?;
                    Err(rusqlite::Error::SqliteFailure(
                        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_BUSY),
                        None,
                    ))
                })
                .unwrap_err();
            assert!(CoreStoreError::retryable_busy_message(&error.to_string()).is_some());
            assert!(request::can_retry());
        }));
        assert_eq!(
            store
                .with_read(|conn| conn
                    .query_row("SELECT count(*) FROM busy_rollback", [], |row| row
                        .get::<_, i64>(0)))
                .unwrap(),
            0
        );
    }

    #[test]
    fn store_busy_with_an_open_transaction_is_not_retryable() {
        let scratch = ScratchDir::new("store-busy-open-transaction");
        let store = store(&scratch);
        request::tests::ready(request::scope(async {
            let error = store
                .with_conn::<(), _>(|conn| {
                    conn.execute_batch("BEGIN IMMEDIATE")?;
                    Err(rusqlite::Error::SqliteFailure(
                        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_BUSY),
                        None,
                    ))
                })
                .unwrap_err();
            assert!(CoreStoreError::retryable_busy_message(&error.to_string()).is_none());
            assert!(!request::can_retry());
        }));
        // The store library ended it, so that later writes don't land in it.
        assert!(store.with_conn(|conn| Ok(conn.is_autocommit())).unwrap());
    }

    #[test]
    fn store_busy_marker_is_not_inferred_from_driver_message_words() {
        for prefix in ["prefrontal store: ", "prefrontal-core store: "] {
            let marker =
                format!("{prefix}storage backend: [retryable-store-busy] database is locked");
            assert_eq!(
                CoreStoreError::retryable_busy_message(&format!("ask store: {marker}")).as_deref(),
                Some("ask store: prefrontal store: storage backend: database is locked")
            );
            assert!(
                CoreStoreError::retryable_busy_message(&format!("no such table: {marker}"))
                    .is_none()
            );
            assert!(CoreStoreError::retryable_busy_message(&format!(
                "{prefix}storage backend: database is locked"
            ))
            .is_none());
        }
    }

    #[test]
    fn store_failure_decodes_current_and_legacy_prefixes() {
        for prefix in ["prefrontal store: ", "prefrontal-core store: "] {
            assert_eq!(
                StoreFailure::decode(&format!("{prefix}storage backend: no such table: asks")),
                StoreFailure::Backend
            );
            assert!(CoreStoreError::is_move_frozen_message(&format!(
                "work-graph store: {prefix}storage backend: Invalid parameter name: agent_move_frozen"
            )));
            assert_eq!(
                CoreStoreError::move_released_detail(&format!(
                    "ask store: {prefix}storage backend: Invalid parameter name: agent_move_released: peer"
                )),
                Some("peer")
            );
        }
    }

    #[test]
    fn store_busy_after_an_earlier_committed_writer_is_not_retryable() {
        let scratch = ScratchDir::new("store-busy-after-commit");
        let store = store(&scratch);
        request::tests::ready(request::scope(async {
            store
                .with_conn(|conn| conn.execute_batch("CREATE TABLE busy_committed(value INTEGER)"))
                .unwrap();
            let error = store
                .with_read::<(), _>(|_| {
                    Err(rusqlite::Error::SqliteFailure(
                        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_BUSY),
                        None,
                    ))
                })
                .unwrap_err();
            assert!(CoreStoreError::retryable_busy_message(&error.to_string()).is_none());
            assert!(!request::can_retry());
        }));
    }

    #[test]
    fn store_busy_locked_read_is_retryable_but_other_driver_errors_are_not() {
        let scratch = ScratchDir::new("store-busy-locked");
        let store = store(&scratch);
        for (code, retryable) in [
            (rusqlite::ffi::SQLITE_LOCKED, true),
            (rusqlite::ffi::SQLITE_BUSY, true),
            (rusqlite::ffi::SQLITE_IOERR, false),
        ] {
            request::tests::ready(request::scope(async {
                let error = store
                    .with_read::<(), _>(|_| {
                        Err(rusqlite::Error::SqliteFailure(
                            rusqlite::ffi::Error::new(code),
                            None,
                        ))
                    })
                    .unwrap_err();
                assert_eq!(
                    CoreStoreError::retryable_busy_message(&error.to_string()).is_some(),
                    retryable
                );
            }));
        }
    }

    /// A refusal raised inside a transaction keeps its typed kind through both
    /// connection wrappers, and its rendered text is what callers always got.
    #[test]
    fn named_refusals_survive_the_connection_wrappers() {
        let scratch = ScratchDir::new("core-store-error-kind-refusal");
        let store = store(&scratch);
        let written = store
            .with_conn(|_| -> rusqlite::Result<()> {
                Err(StoreRefusal::IdempotencyConflict.error_with("arguments changed"))
            })
            .unwrap_err();
        assert_eq!(written.refusal(), Some(StoreRefusal::IdempotencyConflict));
        assert_eq!(
            written.to_string(),
            "prefrontal store: storage backend: Invalid parameter name: \
             idempotency_conflict: arguments changed"
        );
        let read = store
            .with_read(|_| -> rusqlite::Result<()> {
                Err(StoreRefusal::SinkFlowNotInstalled.error())
            })
            .unwrap_err();
        assert_eq!(read.refusal(), Some(StoreRefusal::SinkFlowNotInstalled));

        // A payload that only mentions a refusal's spelling is not that refusal.
        let unnamed = store
            .with_conn(|_| -> rusqlite::Result<()> {
                Err(rusqlite::Error::InvalidParameterName(
                    "unexpected sink_input_conflict row".into(),
                ))
            })
            .unwrap_err();
        assert_eq!(unnamed.kind(), CoreStoreErrorKind::Other);
    }

    #[test]
    fn driver_failures_are_classified_by_their_sqlite_code() {
        let scratch = ScratchDir::new("core-store-error-kind-driver");
        let store = store(&scratch);
        let missing = store
            .with_read(|conn| conn.query_row("SELECT 1 WHERE 0", [], |row| row.get::<_, i64>(0)))
            .unwrap_err();
        assert_eq!(missing.kind(), CoreStoreErrorKind::NotFound);
        let constraint = store
            .with_conn(|conn| {
                conn.execute_batch(
                    "CREATE TEMP TABLE error_kind_probe(id INTEGER PRIMARY KEY);
                     INSERT INTO error_kind_probe(id) VALUES (1);
                     INSERT INTO error_kind_probe(id) VALUES (1);",
                )
            })
            .unwrap_err();
        assert_eq!(constraint.kind(), CoreStoreErrorKind::Constraint);
        let syntax = store
            .with_conn(|conn| conn.execute_batch("NOT VALID SQL"))
            .unwrap_err();
        assert_eq!(syntax.kind(), CoreStoreErrorKind::Backend);
        assert_eq!(
            CoreStoreErrorKind::of_driver_error(&rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_BUSY),
                None,
            )),
            CoreStoreErrorKind::Busy
        );
    }
}

#[cfg(test)]
mod read_only_tests {
    use super::*;

    fn read_with(store: &AlfonsoCoreStore, pooled: bool, sql: &str) -> Result<i64, CoreStoreError> {
        let query = |conn: &Connection| conn.query_row(sql, [], |row| row.get(0));
        if pooled {
            store.with_read(query)
        } else {
            store.with_conn(query)
        }
    }

    fn path(name: &str) -> std::path::PathBuf {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        crate::scratch_root().join(format!(
            "prefrontal-core-store-{name}-{}-{nonce}.db",
            std::process::id()
        ))
    }

    #[test]
    fn breaker_store_uses_sqlite_readonly_flags_and_skips_migrations() {
        let path = path("readonly");
        let descriptor = dev_descriptor("readonly-test", path.to_string_lossy());
        let writable = open_migrated_for_tests(&descriptor).unwrap();
        writable
            .with_conn(|connection| {
                connection.execute_batch(
                    "CREATE TABLE breaker_probe (value TEXT);\n                     PRAGMA user_version = 731;",
                )
            })
            .unwrap();
        let schema_version_before = writable
            .with_conn(|connection| {
                connection.query_row("PRAGMA schema_version", [], |row| row.get::<_, i64>(0))
            })
            .unwrap();
        drop(writable);

        let readonly = AlfonsoCoreStore::open_read_only(&descriptor).unwrap();
        assert!(readonly.is_read_only());
        assert_eq!(
            readonly
                .with_conn(
                    |conn| conn.query_row("PRAGMA busy_timeout", [], |row| row.get::<_, i64>(0))
                )
                .unwrap(),
            5_000,
            "breaker reads inherit the same five-second timeout as normal store reads"
        );
        let schema_version_after = readonly
            .with_conn(|connection| {
                connection.query_row("PRAGMA schema_version", [], |row| row.get::<_, i64>(0))
            })
            .unwrap();
        assert_eq!(schema_version_after, schema_version_before);
        let error = readonly
            .execute_sql_for_test("INSERT INTO breaker_probe(value) VALUES ('must fail')")
            .unwrap_err();
        assert!(
            error.to_string().to_ascii_lowercase().contains("readonly"),
            "SQLite itself must reject writes through the breaker handle: {error}"
        );
        let skew = readonly
            .with_conn(|connection| {
                connection.query_row("SELECT missing_breaker_column", [], |_| Ok(()))
            })
            .unwrap_err();
        assert!(skew.to_string().starts_with("breaker_schema_skew:"));
        assert!(skew.to_string().contains("missing_breaker_column"));
    }

    #[test]
    fn breaker_reads_distinguish_schema_skew_from_other_sqlite_errors() {
        let dir = ScratchDir::new("breaker-read-errors");
        let path = dir.path().join("store.db");
        let descriptor = dev_descriptor("breaker-read-errors", path.to_string_lossy());
        let writer = Connection::open(&path).unwrap();
        writer
            .execute_batch(
                "CREATE TABLE breaker_probe(value INTEGER); INSERT INTO breaker_probe VALUES(7)",
            )
            .unwrap();
        let readonly = AlfonsoCoreStore::open_read_only(&descriptor).unwrap();
        readonly
            .with_conn(|conn| conn.busy_timeout(std::time::Duration::from_millis(1)))
            .unwrap();

        writer.execute_batch("BEGIN EXCLUSIVE").unwrap();
        for pooled in [false, true] {
            let error = read_with(&readonly, pooled, "SELECT value FROM breaker_probe")
                .unwrap_err()
                .to_string();
            assert!(!error.contains("breaker_schema_skew:"), "{error}");
            assert!(error.contains("database is locked"), "{error}");
        }
        writer.execute_batch("ROLLBACK").unwrap();

        for pooled in [false, true] {
            for sql in [
                "SELECT value FROM missing_breaker_table",
                "SELECT missing_breaker_column FROM breaker_probe",
            ] {
                let error = read_with(&readonly, pooled, sql).unwrap_err().to_string();
                assert!(error.starts_with("breaker_schema_skew:"), "{error}");
            }
            for (sql, cause) in [
                ("SELECT FROM breaker_probe", "syntax error"),
                (
                    "INSERT INTO breaker_probe VALUES(8) RETURNING value",
                    "readonly",
                ),
            ] {
                let error = read_with(&readonly, pooled, sql).unwrap_err().to_string();
                assert!(!error.contains("breaker_schema_skew:"), "{error}");
                assert!(error.contains(cause), "{error}");
            }
        }

        for pooled in [false, true] {
            assert_eq!(
                read_with(&readonly, pooled, "SELECT value FROM breaker_probe").unwrap(),
                7
            );
        }
    }
}

// ── shared domain helpers (used by every src/<domain>.rs) ───────────────────

fn run_boot_freelist_reclaim(conn: &Connection) -> rusqlite::Result<()> {
    let page_count: i64 = conn.query_row("PRAGMA page_count", [], |row| row.get(0))?;
    let freelist_count: i64 = conn.query_row("PRAGMA freelist_count", [], |row| row.get(0))?;
    let page_size: i64 = conn.query_row("PRAGMA page_size", [], |row| row.get(0))?;
    if page_count <= 0
        || page_count.saturating_mul(page_size) <= FREELIST_RECLAIM_MIN_STORE_BYTES
        || freelist_count.saturating_mul(100) <= page_count * FREELIST_RECLAIM_RATIO_PERCENT
    {
        return Ok(());
    }

    let reclaimable_mb = freelist_count.saturating_mul(page_size) / (1024 * 1024);
    let ratio = (freelist_count as f64 / page_count as f64) * 100.0;
    let auto_vacuum: i64 = conn.query_row("PRAGMA auto_vacuum", [], |row| row.get(0))?;
    if auto_vacuum == 0 {
        eprintln!(
            "[prefrontal-core-store] WARN: freelist reclaimable_mb={reclaimable_mb} ratio={ratio:.1}% auto_vacuum=OFF; run `store.vacuum` (full VACUUM) during an operator maintenance window"
        );
        return Ok(());
    }

    eprintln!(
        "[prefrontal-core-store] INFO: freelist ratio={ratio:.1}% reclaimable_mb={reclaimable_mb}; running incremental_vacuum"
    );
    conn.execute_batch("PRAGMA incremental_vacuum")
}

#[cfg(feature = "test-support")]
std::thread_local! {
    static TEST_NOW_MS: std::cell::Cell<Option<i64>> = const { std::cell::Cell::new(None) };
}

/// A thread-local store clock for synchronous wire dispatch in tests. Dropping
/// the guard restores the previous clock; it must stay on its creating thread.
#[cfg(feature = "test-support")]
pub struct InjectedClock {
    previous: Option<i64>,
    _thread_bound: std::marker::PhantomData<std::rc::Rc<()>>,
}

#[cfg(feature = "test-support")]
impl InjectedClock {
    pub fn set(now: i64) -> Self {
        Self {
            previous: TEST_NOW_MS.with(|clock| clock.replace(Some(now))),
            _thread_bound: std::marker::PhantomData,
        }
    }

    pub fn set_now(&self, now: i64) {
        TEST_NOW_MS.with(|clock| clock.set(Some(now)));
    }
}

#[cfg(feature = "test-support")]
impl Drop for InjectedClock {
    fn drop(&mut self) {
        TEST_NOW_MS.with(|clock| clock.set(self.previous));
    }
}

pub(crate) fn now_ms() -> i64 {
    #[cfg(feature = "test-support")]
    if let Some(now) = TEST_NOW_MS.with(|clock| clock.get()) {
        return now;
    }
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Mint an id `<prefix>_<16hex>` from 64 random bits via SQLite's randomblob
/// (no Rust rng dependency).
///
/// The id used to carry 32 random bits, which is fine inside one store but not
/// once stores on several machines mint ids that may meet in one place: two
/// stores minting n ids with one prefix collide with probability about n²/2³³,
/// roughly even odds at 77,000 ids. 64 bits moves that point to about five
/// billion ids, the width the artifact, wake-fire and wake-policy ids already
/// use. The ids stay random rather than machine-scoped so they keep carrying no
/// machine or clock, and rows minted before the change keep their 8-hex ids:
/// nothing parses the width except the lane-id check, which accepts both.
pub(crate) fn mint_id(conn: &Connection, prefix: &str) -> rusqlite::Result<String> {
    let hex: String = conn.query_row("SELECT lower(hex(randomblob(8)))", [], |r| r.get(0))?;
    Ok(format!("{prefix}_{hex}"))
}

/// Pins `.cargo/config.toml`'s `LIBSQLITE3_FLAGS`: with SQLite memory statistics
/// on, every allocation takes one process-wide mutex and the parallel test suite
/// spends most of its time in the kernel. If the flag is dropped, this test fails by name.
#[cfg(test)]
mod sqlite_compile_options_tests {
    use super::{dev_descriptor, open_migrated_for_tests, ScratchDir};

    #[test]
    fn bundled_sqlite_has_the_wal_reset_fix() {
        let scratch = ScratchDir::new("wal-reset-fix");
        let store = open_migrated_for_tests(&dev_descriptor(
            "wal-reset-fix",
            scratch.path().join("store.sqlite").to_string_lossy(),
        ))
        .unwrap();
        let version: String = store
            .with_conn(|conn| conn.query_row("SELECT sqlite_version()", [], |row| row.get(0)))
            .unwrap();
        let parts: Vec<u32> = version
            .split('.')
            .map(|part| part.parse().unwrap())
            .collect();
        assert!(parts.as_slice() >= &[3, 51, 3], "SQLite reported {version}");
    }

    #[test]
    fn bundled_sqlite_is_built_without_memory_statistics() {
        let conn = rusqlite::Connection::open_in_memory().expect("open in-memory sqlite");
        let used: i64 = conn
            .query_row(
                "SELECT sqlite_compileoption_used('DEFAULT_MEMSTATUS=0')",
                [],
                |row| row.get(0),
            )
            .expect("read compile option");
        assert_eq!(
            used, 1,
            "bundled SQLite was built with memory statistics on; .cargo/config.toml must set LIBSQLITE3_FLAGS=-DSQLITE_DEFAULT_MEMSTATUS=0"
        );
    }
}

mod board_idle;
pub mod write_ledger;

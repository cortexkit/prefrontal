//! Group (a) rows: worker completion and failure, consult completion,
//! awaited work, and delayed worker command-stop warnings.

use super::*;

pub const ROWS: &[FamilyRow] = &[
    FamilyRow {
        family: "worker_queue",
        group: Some(Group::A),
        status: Status::Moved,
        producers: &["prefrontal_core_store::AlfonsoCoreStore::record_queued_launch_notice"],
        #[cfg(any(test, feature = "test-support"))]
        sites: &[],
        sources: &[],
        identity: "{task_id, queued_at, sequence}",
        currentness: "store: inbox::claim::current, WorkerQueue; still pending without a session",
        principal: "core",
        delegated_source: "worker_queue",
        dnd: Dnd::ExemptDelegatedWork,
        target: Target::Head,
        attention: Attention::Wake,
        replace_key: "none",
        idempotency_key: "worker_queue:{task_id}:{queued_at}:{sequence}",
        residences: &[Residence::OpenCode, Residence::Pi, Residence::Broca],
        templates: &[],
        peer: &[],
        carries: "Hourly owner warnings for never-started queued workers",
    },
    FamilyRow {
        family: "delegated_worker_control",
        group: Some(Group::A),
        status: Status::Moved,
        producers: &["prefrontal_core_store::worker_pause::operator_notice::post"],
        #[cfg(any(test, feature = "test-support"))]
        sites: &[],
        sources: &[],
        identity: "{task_id, pause episode, action}",
        currentness: "none: what the person did to the worker stays true",
        principal: "core",
        delegated_source: "manager_task_pause_event",
        dnd: Dnd::ExemptDelegatedWork,
        target: Target::Head,
        attention: Attention::Wake,
        replace_key: "none",
        idempotency_key: "worker-control:{task_id}:{episode}:{action}",
        residences: &[Residence::OpenCode, Residence::Pi, Residence::Broca],
        templates: &[],
        peer: &[],
        carries: "The person paused or resumed a worker from an app",
    },
    FamilyRow {
        family: "worker_scope_stop",
        group: Some(Group::A),
        status: Status::Moved,
        producers: &[
            "manager_runtime::worker_scope_kill::ManagerRuntime::record_scope_kill_notice",
            "prefrontal_core_store::AlfonsoCoreStore::record_scope_kill_notice",
        ],
        #[cfg(any(test, feature = "test-support"))]
        sites: &[
            site("crates/prefrontal-core-module/src/worker_scope_kill.rs", "ManagerRuntime::record_scope_kill_notice", "\"notify_parent\""),
            site("crates/prefrontal-core-store/src/scope_kill.rs", "AlfonsoCoreStore::record_scope_kill_notice", "'notify_parent'"),
        ],
        // This producer was moved before release, so there are no legacy rows to adopt.
        sources: &[],
        identity: "{task_id, scope_epoch, provider}, identified by the durable stop effect_id",
        currentness: "store: inbox::claim::current, WorkerScopeStop; the stop effect is still unsettled",
        principal: "core",
        delegated_source: "worker_scope_stop",
        dnd: Dnd::ExemptDelegatedWork,
        target: Target::Head,
        attention: Attention::Wake,
        replace_key: "none",
        idempotency_key: "scope-stop-notice-{effect_id}",
        // As for completion notices, the session resolver also handles a worker parent.
        residences: &[Residence::OpenCode, Residence::Pi, Residence::Broca],
        templates: &[],
        peer: &[],
        carries: "Worker command-stop warnings after cancellation",
    },
    FamilyRow {
        family: "worker_completion",
        group: Some(Group::A),
        status: Status::Moved,
        producers: &[
            "task_lifecycle::service_completion::WorkService::finalize_terminal_durable_at_row_version",
            "prefrontal_core_store::manager::AlfonsoCoreStore::terminalize_with_completion",
        ],
        // The terminal transition's notify intent and the count lines written
        // onto it. The reconcile tick's prompt hook and the dispatch-time text
        // composer stay with the effect path, which still serves group (f)'s
        // notices and the redrive of adopted legacy intents.
        #[cfg(any(test, feature = "test-support"))]
        sites: &[
            site(
                "crates/prefrontal-core-module/src/task_lifecycle/service_completion.rs",
                "WorkService::finalize_terminal_durable_at_row_version",
                "\"notify_parent\"",
            ),
            site(
                "crates/prefrontal-core-store/src/manager.rs",
                "note_inbox_counts_on_notices",
                "\"notify_parent\"",
            ),
        ],
        sources: &[LegacySource {
            source: "effect_intent(effect_type=notify_parent, source_task_id set)",
            unit_key: "effect_id (one notice per terminal transition of a run)",
            supersedes: "the notify_parent intent, when no copy is in custody",
            keeps: "the task's terminal row and result",
            content: "the intent payload's prompt text (finished or failed, with error and recovery detail)",
            custody: "intent status sent_pending, outcome_unknown or a Pi plugin delivery link",
        }],
        identity: "{task_id, run} (run = the run's started_at, as in the run-scoped intent ids)",
        currentness: "store: inbox::adopt_a::worker_run_current, the task is still in the recorded \
                      run (a follow-up run makes the notice obsolete)",
        principal: "core",
        delegated_source: "worker_completion",
        dnd: Dnd::ExemptDelegatedWork,
        target: Target::Head,
        attention: Attention::Wake,
        replace_key: "none",
        idempotency_key: "worker_completion:{task_id}:{run}",
        // A head parent, or a worker parent for a worker launched by a worker.
        residences: &[Residence::OpenCode, Residence::Pi, Residence::Broca],
        templates: &["worker_completion.notice.v1"],
        peer: &[],
        carries: "Worker completion and terminal failure",
    },
    FamilyRow {
        family: "consult_completion",
        group: Some(Group::A),
        status: Status::Moved,
        producers: &[
            "prefrontal_core_store::consult::terminalize_consult_inner",
            "prefrontal_core_store::consult::insert_incomplete_fire_notify",
        ],
        // The terminal consult's notify intent, the incomplete-fire
        // compensation's intent, and the status read of the consult's wake,
        // which now reads the inbox item (and a legacy wake by its id).
        #[cfg(any(test, feature = "test-support"))]
        sites: &[
            site(
                "crates/prefrontal-core-store/src/consult.rs",
                "AlfonsoCoreStore::terminalize_consult_inner",
                "'notify_parent'",
            ),
            site(
                "crates/prefrontal-core-store/src/consult.rs",
                "insert_incomplete_fire_notify",
                "'notify_parent'",
            ),
            site(
                "crates/prefrontal-core-store/src/consult.rs",
                "AlfonsoCoreStore::consult_notify_status",
                "'notify_parent'",
            ),
        ],
        sources: &[LegacySource {
            source: "effect_intent(effect_type=notify_parent) recorded with the consult's terminal row",
            unit_key: "effect_id (one notice per consult terminalization)",
            supersedes: "the notify_parent intent, when no copy is in custody",
            keeps: "the consult row, staged output and artifact path",
            content: "the intent payload: digest plus output path (full result when the artifact write failed)",
            custody: "intent status sent_pending, outcome_unknown or a Pi plugin delivery link",
        }],
        identity: "{consult_id, attempt} (attempt = the terminal phase epoch, or incomplete_fire)",
        currentness: "none: a terminal consult stays terminal",
        principal: "core",
        delegated_source: "consult_completion",
        dnd: Dnd::ExemptDelegatedWork,
        target: Target::Head,
        attention: Attention::Wake,
        replace_key: "none",
        idempotency_key: "consult_completion:{consult_id}:{attempt}",
        // The caller: a head, or a worker that asked for the consult.
        residences: &[Residence::OpenCode, Residence::Pi, Residence::Broca],
        templates: &["consult_completion.notice.v1"],
        peer: &[],
        carries: "Athena consult completion/failure (including campaign terminal publication)",
    },
    FamilyRow {
        family: "campaign_notice",
        group: Some(Group::A),
        status: Status::Moved,
        producers: &[
            "campaign::scaffolding::dispatch_campaign_approval_wake",
            "prefrontal_core_store::campaign::insert_notify_intent",
        ],
        // The approval wake's recorded intent, and the store's report and
        // correction intent insert and its replay check, which now insert and
        // compare inbox items.
        #[cfg(any(test, feature = "test-support"))]
        sites: &[
            site(
                "crates/prefrontal-campaign/src/campaign/scaffolding.rs",
                "dispatch_campaign_approval_wake",
                "\"notify_parent\"",
            ),
            site(
                "crates/prefrontal-core-store/src/campaign.rs",
                "insert_notify_intent",
                "'notify_parent'",
            ),
            site(
                "crates/prefrontal-core-store/src/campaign.rs",
                "notify_intent_matches",
                "'notify_parent'",
            ),
        ],
        sources: &[LegacySource {
            source: "effect_intent(effect_type=notify_parent, effect_id notify-approval-* or the report publication id)",
            unit_key: "effect_id (approval and report publication are separate subjects)",
            supersedes: "the notify_parent intent, when no copy is in custody",
            keeps: "the campaign's approval and publication state",
            content: "the intent payload's prompt text",
            custody: "intent status sent_pending, outcome_unknown or a Pi plugin delivery link",
        }],
        identity: "{campaign_id, subject: approval | report_publication, revision}",
        currentness: "none: a notice names its revision, and a newer revision posts its own notice",
        principal: "core",
        delegated_source: "campaign_notice",
        dnd: Dnd::ExemptDelegatedWork,
        target: Target::Head,
        attention: Attention::Wake,
        replace_key: "none",
        idempotency_key: "campaign_notice:{notice id} (notify-approval-{campaign}-r{revision}, \
                          or the report publication's notice id)",
        // The caller: a head, or a worker that fired the campaign.
        residences: &[Residence::OpenCode, Residence::Pi, Residence::Broca],
        templates: &["campaign_notice.notice.v1"],
        peer: &[],
        carries: "Campaign approval and campaign report publication",
    },
    // No producer writes this family now; retain the legacy delivery policy.
    FamilyRow {
        family: "sidekick_answer",
        group: Some(Group::A),
        status: Status::Moved,
        producers: &[],
        #[cfg(any(test, feature = "test-support"))]
        sites: &[],
        sources: &[],
        identity: "{request_id, outcome: answer | failure | timeout | lost}",
        currentness: "legacy; migration 664 converts or retires these inbox items",
        principal: "core",
        delegated_source: "sidekick_answer",
        dnd: Dnd::ExemptDelegatedWork,
        target: Target::Head,
        attention: Attention::Wake,
        replace_key: "none",
        idempotency_key: "sidekick_answer:{request_id}",
        residences: HEADS,
        templates: &[],
        peer: &[],
        carries: "Background sidekick answer, failure, timeout or restart-loss notice",
    },
    FamilyRow {
        family: "awaited_work_result",
        group: Some(Group::A),
        status: Status::Moved,
        producers: &[
            "awaited_work::delivery::core_notice",
            "prefrontal_core_store::awaited_work::delivery::AlfonsoCoreStore::admit_awaited_work_notice",
        ],
        #[cfg(any(test, feature = "test-support"))]
        sites: &[],
        sources: &[LegacySource {
            source: "sidekick_detached_request and its sidekick_answer item or prompt_session intent, when present",
            unit_key: "sidekick request id",
            supersedes: "unsent legacy prompt_session intentions and obsolete sidekick_answer items",
            keeps: "the result in awaited_work and immutable bytes of any started send",
            content: "staged module progress or result; for migrated sidekick results, the stored answer or notice text",
            custody: "a linked in-flight inbox attempt or a legacy effect that might have presented the notice",
        }],
        identity: "{module, work_key, progress_seq}",
        currentness: "store: awaited_work::delivery::current; the notice is still linked to staged progress or an undelivered result",
        principal: "core",
        delegated_source: "awaited_work_result",
        dnd: Dnd::ExemptDelegatedWork,
        target: Target::HeadOrWorker,
        attention: Attention::Wake,
        replace_key: "none",
        idempotency_key: "awaited_work_result:<sha256(module, work_key, result or progress sequence)>",
        residences: &[Residence::OpenCode, Residence::Pi, Residence::Broca],
        templates: &[],
        peer: &[],
        carries: "Progress and results for awaited module work, including background sidekick requests",
    },
];

//! Manager operations shared by the wire and core's own tools after admission.

use std::sync::Arc;

use prefrontal_base::heap_future::heap_future;
use prefrontal_core_module::{manager_runtime::ManagerRuntime, op_error::ManagerOpError};
use serde_json::Value;
use subc_protocol::scope::{ScopeKind, ScopeStamp};

use crate::operations::Op;

pub(crate) async fn serve(
    runtime: &Arc<ManagerRuntime>,
    scope: Option<&ScopeStamp>,
    op: Op,
    params: Value,
) -> Option<Result<Value, ManagerOpError>> {
    use Op::*;

    let scorer = || {
        scope
            .filter(|stamp| stamp.kind == ScopeKind::Head)
            .and_then(|stamp| stamp.attributes.agent_id.clone())
    };
    // Box large futures so every call needn't reserve space for the largest
    // manager operation in each of the frames that polls it.
    let result = match op {
        ManagerPrompt
            if params["backgroundTaskId"]
                .as_str()
                .is_some_and(|id| id.starts_with("acc_")) =>
        {
            return Some(heap_future(|| runtime.answer_tool_permission(scope, params)).await);
        }
        WorkStatus => return Some(runtime.work_status_op(scope, params)),
        WorkSettle => return Some(heap_future(|| runtime.work_settle_as(params, scorer())).await),
        WorkRescore => {
            return Some(heap_future(|| runtime.work_rescore_op(params, scorer())).await)
        }
        ManagerDiscard => return Some(heap_future(|| runtime.discard_as(params, scorer())).await),
        RunnerHeadLocate => runtime.runner_head_locate_op(params),
        DiagnosticsWritesCensus => runtime.diagnostics_writes_census_op(params).await,
        DiagnosticsFindings => runtime.diagnostics_findings_op(params).await,
        HarnessCapabilities => runtime.harness_capabilities_op(params),
        ManagerLaunch => heap_future(|| runtime.launch(params)).await,
        ManagerAdoptOperatorLaunch => {
            heap_future(|| runtime.adopt_operator_launch_op(params)).await
        }
        ManagerRetryQueuedLaunch => heap_future(|| runtime.retry_queued_launch_op(params)).await,
        WorkRenderShow => runtime.work_render_show_op(params).await,
        WorkRenderScopedList => runtime.work_render_scoped_list_op(params),
        WorkRenderValue => runtime.work_render_value_op(params),
        WorkListScoped => runtime.work_list_scoped_op(params).await,
        WorkShowComposite => heap_future(|| runtime.work_show_composite_op(params)).await,
        WorkResolveAlias => runtime.work_resolve_alias_op(params),
        StoreVacuum => runtime.store_vacuum_op(),
        ManagerGetTask => runtime.get_task_op(params),
        ManagerListTasksForParent => runtime.list_tasks_for_parent_op(params),
        WorkRestamp => heap_future(|| runtime.work_restamp_op(params)).await,
        WorkIntegrate => runtime.work_integrate_op_scoped(params).await,
        WorkUnblock => runtime.work_unblock_op(params),
        ManagerCancel => heap_future(|| runtime.cancel_op(params)).await,
        ManagerPause => heap_future(|| runtime.pause_worker_op(params)).await,
        ManagerResume => heap_future(|| runtime.resume_worker_op(params)).await,
        ManagerPrompt => runtime.prompt_request_op(params).await,
        AgentDetails => runtime.agent_details_op(params).await,
        WorkerRoles => runtime.worker_roles_op(params),
        AgentOpenWork => runtime.agent_open_work_op(params),
        WorkRow => runtime.work_row_op(params),
        AgentPersonaChoices => runtime.agent_persona_choices_op(params),
        ScopeDescribeAgent => runtime.scope_describe_agent_op(params).await,
        WorkGraph => runtime.work_graph_op(params, None),
        WorkScoreReport => runtime.work_score_report_op(params).await,
        PeerThread => runtime.peer_thread_op(params),
        PresenceDeliveryGet => runtime.presence_delivery_get_op(params),
        AthenaConsult => heap_future(|| runtime.athena_consult_op(params)).await,
        AthenaListConsults => runtime.athena_list_consults_op(params),
        AthenaGetConsult => runtime.athena_get_consult_op(params).await,
        AthenaRenderView => runtime.athena_render_view_op(params).await,
        AthenaCancelView => heap_future(|| runtime.athena_cancel_view_op(params)).await,
        AthenaCancel => heap_future(|| runtime.athena_cancel_op(params)).await,
        AthenaPause => heap_future(|| runtime.athena_pause_op(params)).await,
        AthenaResume => heap_future(|| runtime.athena_resume_op(params)).await,
        ObserveRecentRuns => runtime.observe_recent_runs_op(params),
        #[cfg(feature = "test-support")]
        ManagerStatus | ManagerTaskState | ManagerGateEval | ManagerRunSweep
        | ManagerRunInboxPass | ManagerForceState | ManagerGetIntent
            if !prefrontal_campaign::campaign::scaffolding::diagnostics_enabled() =>
        {
            Err(ManagerOpError::invalid(&format!(
                "{} is diagnostic-only (disabled)",
                op.row().name
            )))
        }
        #[cfg(feature = "test-support")]
        ManagerStatus => runtime.status(),
        #[cfg(feature = "test-support")]
        ManagerTaskState => runtime.task_state_op(params),
        #[cfg(feature = "test-support")]
        ManagerGateEval => heap_future(|| runtime.gate_eval_op(params)).await,
        #[cfg(feature = "test-support")]
        ManagerRunSweep => heap_future(|| runtime.run_sweep_op()).await,
        #[cfg(feature = "test-support")]
        ManagerRunInboxPass => {
            let inbox_rows = runtime.run_inbox_scheduler_pass().await;
            Ok(serde_json::json!({ "inboxRows": inbox_rows }))
        }
        #[cfg(feature = "test-support")]
        ManagerForceState => runtime.force_state_op(params),
        #[cfg(feature = "test-support")]
        ManagerGetIntent => runtime.get_intent_op(params),
        #[cfg(feature = "heap-profile")]
        DebugHeapProfile => return None,
        AgentHire
        | PersonaSave
        | PersonaSaveForAgent
        | PersonaDelete
        | PersonaRequestStatus
        | PersonaRead
        | PersonaList
        | PersonaPreview
        | PersonaPublishPrepare
        | AgentSetPurpose
        | AgentSetSupervisor
        | AgentCreate
        | AgentResolve
        | AgentResolveName
        | AgentList
        | AgentAvatarRead
        | AgentPeerRoster
        | AgentDeliver
        | AgentRename
        | AgentUpdateTag
        | AgentSetLabels
        | AgentSetAvatar
        | AgentSetGithubIdentity
        | AgentGithubIdentity
        | AgentDispose
        | AgentMerge
        | AgentImport
        | WorkCreate
        | WorkExecutions
        | AttachmentBegin
        | AttachmentAppend
        | AttachmentStatus
        | AttachmentCommit
        | ArtifactCreate
        | ArtifactAppend
        | ArtifactSeal
        | ArtifactRead
        | ArtifactGet
        | ArtifactListForUser
        | ReviewListForUser
        | ArtifactStat
        | ArtifactReadRange
        | PeerEnqueueMessage
        | AskRecord
        | AskGet
        | AskAttachmentContent
        | AskRequestClarification
        | AskListPendingForUser
        | AskPersistAnswer
        | AskKeepForLater
        | AskReopen
        | AskResolveUserAsk
        | AskResolveUserAskChecked
        | NoticeList
        | NoticeRead
        | NoticeDismiss
        | NoticeMute
        | NoticeUnmute
        | BoardPost
        | BoardRetire
        | BoardUpdate
        | BoardState
        | BoardVersions
        | BoardRegisterPrimary
        | BoardRender
        | RoomsCreate
        | RoomsInvite
        | RoomsJoin
        | RoomsLeave
        | RoomsRemove
        | RoomsPost
        | RoomsSignal
        | RoomsAdjourn
        | RoomsAck
        | RoomsMarkRead
        | RoomsRepair
        | RoomsDismissRejected
        | RoomsRead
        | RoomsReadForUser
        | RoomsList
        | RoomsListForUser
        | ReviewCreate
        | ReviewRound
        | ReviewRespond
        | ReviewSetState
        | ReviewGet
        | ReviewList
        | ReviewWatch
        | ReviewDiff
        | WakeCreate
        | PolicyResolve
        | PolicySet
        | PolicyList
        | WindowCheck
        | FleetStatus
        | AwaitedWorkApprovals
        | CodemodeRunScopeOpen
        | CodemodeRunScopeClose
        | DiagnosticsMemory
        | AgentSetPersona
        | AttributionRead
        | PersonaWorkspaceDocument
        | WorkerDescribe
        | PageBundle
        | EventsGet
        | DeliveryReceipt
        | RunnerHeadAdopt
        | RunnerHeadPrepare
        | RunnerHeadStart
        | RunnerHeadFreshSession
        | RunnerHeadImportHistory
        | RunnerHeadInstallView
        | RunnerHeadRelease
        | RunnerHeadAttach
        | RunnerHeadRefresh
        | RunnerHeadRefetchAll
        | RunnerHeadSetModel
        | HeadReaderGrant
        | HeadReaderEnd
        | HeadReaderList
        | HeadReaderBoard
        | RunnerHeadFlush
        | RunnerHeadPendingChanges
        | RunnerHeadModelChangeCosts
        | RunnerHeadStatus
        | SinkDigest
        | SinkStatus
        | SinkNoticeSend
        | SinkNoticeResolve
        | NoticePost
        | NoticeResolve
        | SinkBoard
        | SinkRoomPost
        | SinkWaitResolve
        | BoardRead
        | BoardWaitsOnMe
        | BoardReportsCheckIn
        | WorkUnsettled
        | AgentFacts
        | ProjectResolve
        | ProjectFolderCheck
        | ProjectFolderHold
        | SessionNotice
        | SessionUserCommand
        | SessionUserCommandStatus
        | PersonaRender
        | PersonaCheck
        | PersonaActiveRevision
        | PersonaFlush
        | PersonaRollback
        | SidekickModuleRequests
        | SidekickModuleStop
        | OperatorFileStatus
        | OperatorFileRead
        | OperatorFileReadRange
        | OperatorDirList
        | FolderBrowse
        | PushSenderKeys
        | PushSenderKeyAck
        | PushConfirmationWaiting
        | PushConfirmationEnded
        | PermissionsList
        | PermissionsRevoke
        | DndSet
        | DndClear
        | InboxPost
        | MailNoticeSubmit
        | MailNoticeWithdraw
        | MailNoticeRead
        | MailNoticeClose
        | InboxWithdraw
        | ChatDeliver
        | ChatRevoke
        | VoiceCallDeliver
        | RoleDescribe
        | AwaitedWorkOpen
        | AwaitedWorkFinish
        | AwaitedWorkProgress
        | AwaitedWorkCancel
        | AwaitedWorkSync
        | AwaitedWorkList
        | WorkerEscapeRequest
        | WorkerEscapeWait
        | WorkerEscapeCancel
        | AskWatchPendingForUser
        | FleetStatusWatch
        | AwaitedWorkApprovalsWatch
        | AgentSwitchStatusWatch
        | AgentConfigurationWatch
        | BoardVersionsWatch
        | RoomsWatchForUser
        | RoomsPostsWatch
        | NoticeWatch
        | WorkGraphWatch
        | ArtifactListForUserWatch
        | ReviewListForUserWatch
        | PersonaListWatch
        | PresenceDeliveryWatch
        | AgentConfiguration
        | AgentConfigure
        | ProjectRemovalReview
        | ProjectRemovalStatus
        | ProjectRemovalDeletedChats
        | SessionOpen
        | SessionList
        | SessionKeptOnRestore
        | SessionWatch
        | SessionDelete
        | SessionRename
        | SessionPersonas
        | ChatHosts
        | SessionSetPersonas
        | SessionSetModel
        | SessionModelChangeCosts
        | QuickSessionFolder
        | RestoreHere
        | RestoreHereSince
        | AgentChatSwitches
        | AgentSleep
        | AgentPersonWrote
        | CommandsDescribe
        | CommandsPreview
        | CommandsRun
        | ChatKeptPartDrop
        | SessionDescribe
        | WorkerControl
        | WorkerControlState
        | AgentSwitchHarness
        | AgentSwitchHarnessCancel
        | AgentSwitchStatus
        | AgentSwitchTargets
        | ImportStart
        | ImportStatus
        | ImportList
        | ImportWatch
        | ImportRetry
        | PersonaFlowsList
        | PersonaFlowsOverride
        | FleetBoardItem
        | FleetWaitsOn
        | FleetWorkspaceRead
        | AskGetActiveForTask
        | AskPromptCampaign
        | GatherCancel
        | GatherWaitStatus
        | WorkCampaignView
        | WorkCancelCampaignItem
        | WorkGet
        | WorkRearmSlice
        | WorkRenderPrompt
        | WorkRenderWait
        | WorkSetStatus
        | WorkStampMerged
        | PeerListPeers
        | PeerListInbox
        | PeerCountInbox
        | PeerGetInboxMessage
        | PeerMarkRead
        | PeerDiscardMessage
        | PeerRender
        | AskAppendContext
        | AskUpdateUserAsk
        | AskSupervisorAnswer
        | AskSupervisorEscalate
        | AskRender
        | RoomsRsvp
        | RoomsEnter
        | RoomsPollOpen
        | RoomsPollVote
        | RoomsPollClose
        | RoomsGrantStage
        | RoomsReleaseStage
        | RoomsAgendaAdvance
        | RoomsTool
        | RoomsWaitStep => return None,
    };
    runtime
        .recheck_queued_notices_after_mutation(op.row().name, None)
        .await;
    Some(result)
}

#[cfg(test)]
#[test]
fn request_dispatch_polls_within_a_bounded_stack() {
    let (handler, _) = crate::bind_identity_tests::initialized_handler_at();
    let runtime = Arc::clone(&handler.state().unwrap().manager);
    // Even a non-manager op must enter the whole match's poll frame. This
    // budget catches building large handler futures inline in that frame.
    let call = Box::pin(async move {
        heap_future(|| serve(&runtime, None, Op::AskRecord, serde_json::json!({}))).await
    });
    let reply = std::thread::Builder::new()
        .stack_size(160 * 1024)
        .spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(call)
        })
        .unwrap()
        .join()
        .expect("manager dispatch fits its stack budget");
    assert!(reply.is_none());
}

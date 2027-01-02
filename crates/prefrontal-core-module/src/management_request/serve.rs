//! Select a handler for a known, admitted management operation.

use super::*;
#[path = "mail_notice.rs"]
mod mail_notice;
use phone_watch::WatchOp;
use prefrontal_base::heap_future::heap_future;
use runner_heads::Action;
use store::StoreOp;

pub(super) async fn serve(op: Op, request: Request<'_>) -> HandlerOutcome {
    use Op::*;
    match op {
        // App-specific admission and watches.
        ProjectRemovalReview | ProjectRemovalStatus | ProjectRemovalDeletedChats => {
            heap_future(|| app_operation::project_removal(request)).await
        }
        SessionOpen
        | SessionList
        | SessionWatch
        | SessionDelete
        | SessionRename
        | SessionPersonas
        | SessionSetPersonas
        | SessionSetModel
        | SessionModelChangeCosts => heap_future(|| app_operation::quick_session(request)).await,
        QuickSessionFolder => heap_future(|| app_operation::quick_session_folder(request)).await,
        SessionKeptOnRestore => crate::restored_start::kept_sessions::serve(
            &request.state.store,
            request.route_context.as_ref(),
            request.envelope.params,
        ),
        RestoreHere | RestoreHereSince => crate::restored_start::here(
            &request.state.store,
            request.route_context.as_ref(),
            request.envelope.params,
            matches!(op, RestoreHereSince),
        ),
        ChatHosts => heap_future(|| app_operation::chat_hosts(request)).await,
        AgentChatSwitches => heap_future(|| app_operation::chat_switches(request)).await,
        AgentSleep => heap_future(|| app_operation::sleep(request)).await,
        AgentPersonWrote => heap_future(|| app_operation::person_wrote(request)).await,
        CommandsDescribe | CommandsPreview | CommandsRun => {
            heap_future(|| app_operation::chat_commands::serve(request, op)).await
        }
        ChatKeptPartDrop => {
            heap_future(|| app_operation::chat_commands::kept_parts::serve(request)).await
        }
        WorkerControl | WorkerControlState => {
            heap_future(|| app_operation::worker_control(request)).await
        }
        AgentSwitchHarness | AgentSwitchHarnessCancel | AgentSwitchStatus | AgentSwitchTargets => {
            heap_future(|| app_operation::harness_switch(request)).await
        }
        AgentConfiguration | AgentConfigure => {
            heap_future(|| app_operation::agent_configuration(request)).await
        }
        AskWatchPendingForUser => {
            heap_future(|| app_operation::watch(request, WatchOp::PendingAsks)).await
        }
        FleetStatusWatch => {
            heap_future(|| app_operation::watch(request, WatchOp::FleetStatus)).await
        }
        AwaitedWorkApprovalsWatch => {
            heap_future(|| app_operation::watch(request, WatchOp::AwaitedWorkApprovals)).await
        }
        AgentSwitchStatusWatch => {
            heap_future(|| app_operation::watch(request, WatchOp::HarnessSwitch)).await
        }
        AgentConfigurationWatch => {
            heap_future(|| app_operation::watch(request, WatchOp::AgentConfiguration)).await
        }
        BoardVersionsWatch => {
            heap_future(|| app_operation::watch(request, WatchOp::BoardVersions)).await
        }
        RoomsWatchForUser => heap_future(|| app_operation::watch(request, WatchOp::RoomList)).await,
        RoomsPostsWatch => heap_future(|| app_operation::watch(request, WatchOp::RoomPosts)).await,
        NoticeWatch => heap_future(|| app_operation::watch(request, WatchOp::Notices)).await,
        WorkGraphWatch => heap_future(|| app_operation::watch(request, WatchOp::WorkGraph)).await,
        ArtifactListForUserWatch => {
            heap_future(|| app_operation::watch(request, WatchOp::ArtifactList)).await
        }
        ReviewListForUserWatch => {
            heap_future(|| app_operation::watch(request, WatchOp::ReviewList)).await
        }
        PersonaListWatch => {
            heap_future(|| app_operation::watch(request, WatchOp::PersonaList)).await
        }
        PresenceDeliveryWatch => {
            heap_future(|| app_operation::watch(request, WatchOp::PresenceDelivery)).await
        }

        // Module and flow calls.
        NoticePost | NoticeResolve => heap_future(|| module_services::module_notice(request)).await,
        PermissionsList | PermissionsRevoke => {
            heap_future(|| module_services::permissions(request)).await
        }
        SidekickModuleRequests | SidekickModuleStop => {
            heap_future(|| module_services::sidekick_stop(request)).await
        }
        DeliveryReceipt => heap_future(|| module_services::harness_delivery(request)).await,
        InboxPost | InboxWithdraw => heap_future(|| module_services::inbox(request)).await,
        MailNoticeSubmit | MailNoticeWithdraw | MailNoticeRead | MailNoticeClose => {
            heap_future(|| mail_notice::serve(request, op)).await
        }
        CodemodeRunScopeOpen | CodemodeRunScopeClose => {
            heap_future(|| module_services::codemode_scope(request)).await
        }
        PersonaWorkspaceDocument => {
            heap_future(|| module_services::workspace_document(request)).await
        }
        SessionNotice => heap_future(|| module_services::session_notice(request)).await,
        EventsGet => heap_future(|| module_services::events(request)).await,
        SinkDigest | SinkStatus | SinkNoticeSend | SinkNoticeResolve | SinkBoard | SinkRoomPost
        | SinkWaitResolve | BoardRead | BoardWaitsOnMe | BoardReportsCheckIn | WorkUnsettled => {
            heap_future(|| module_services::flow_sink(request)).await
        }
        ChatDeliver | ChatRevoke => heap_future(|| module_services::chat(request)).await,
        VoiceCallDeliver => heap_future(|| module_services::voice_call(request)).await,

        // Runner head control and delegated readers.
        RunnerHeadAttach => heap_future(|| runner_heads::attach(request)).await,
        RunnerHeadAdopt => heap_future(|| runner_heads::operator(request, Action::Adopt)).await,
        RunnerHeadPrepare => heap_future(|| runner_heads::operator(request, Action::Prepare)).await,
        RunnerHeadStart => heap_future(|| runner_heads::operator(request, Action::Start)).await,
        RunnerHeadFreshSession => {
            heap_future(|| runner_heads::operator(request, Action::FreshSession)).await
        }
        RunnerHeadImportHistory => {
            heap_future(|| runner_heads::operator(request, Action::ImportHistory)).await
        }
        RunnerHeadInstallView => {
            heap_future(|| runner_heads::operator(request, Action::InstallView)).await
        }
        RunnerHeadRelease => heap_future(|| runner_heads::operator(request, Action::Release)).await,
        RunnerHeadRefetchAll => {
            heap_future(|| runner_heads::operator(request, Action::RefetchAll)).await
        }
        RunnerHeadStatus => heap_future(|| runner_heads::operator(request, Action::Status)).await,
        HeadReaderGrant | HeadReaderEnd | HeadReaderList | HeadReaderBoard => {
            heap_future(|| runner_heads::head_reader(request)).await
        }
        RunnerHeadSetModel
        | RunnerHeadFlush
        | RunnerHeadPendingChanges
        | RunnerHeadModelChangeCosts
        | AgentSetPersona => heap_future(|| runner_heads::maintenance(request)).await,
        RunnerHeadRefresh => heap_future(|| runner_heads::refresh(request)).await,

        // User-facing and authorship operations.
        AgentHire => heap_future(|| people::agent_hire(request)).await,
        PersonaSave
        | PersonaSaveForAgent
        | PersonaDelete
        | PersonaRequestStatus
        | PersonaRead
        | PersonaList
        | PersonaPreview
        | PersonaPublishPrepare => heap_future(|| people::persona_authoring(request)).await,
        AgentSetSupervisor => heap_future(|| people::agent_supervisor(request)).await,
        AgentSetPurpose => heap_future(|| people::agent_purpose(request)).await,
        AskKeepForLater => heap_future(|| people::keep_for_later(request)).await,
        AskReopen => heap_future(|| people::reopen_ask(request)).await,
        PushSenderKeys | PushSenderKeyAck => heap_future(|| people::push_auth(request)).await,
        #[cfg(feature = "heap-profile")]
        DebugHeapProfile => heap_future(|| people::heap_profile(request)).await,
        DiagnosticsMemory => heap_future(|| people::memory_report(request)).await,
        DndSet | DndClear => heap_future(|| people::dnd(request)).await,
        OperatorFileStatus
        | OperatorFileRead
        | OperatorFileReadRange
        | OperatorDirList
        | FolderBrowse => heap_future(|| people::disk(request)).await,
        ArtifactListForUser | ReviewListForUser => {
            heap_future(|| people::content_lists(request)).await
        }
        ReviewCreate | ReviewRound | ReviewRespond | ReviewSetState | ReviewGet | ReviewList
        | ReviewWatch | ReviewDiff => heap_future(|| people::reviews(request, op)).await,

        // Operations served by the running manager.
        PersonaFlowsList | PersonaFlowsOverride => {
            heap_future(|| runtime::persona_flows(request)).await
        }
        PersonaRender | PersonaCheck | PersonaActiveRevision | PersonaFlush | PersonaRollback => {
            heap_future(|| runtime::persona(request)).await
        }
        AgentFacts => heap_future(|| runtime::agent_facts(request)).await,
        AwaitedWorkApprovals => heap_future(|| runtime::approvals(request)).await,
        FleetStatus => heap_future(|| runtime::fleet(request)).await,
        AgentCreate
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
        | AgentImport => heap_future(|| runtime::registry(request)).await,
        WakeCreate => heap_future(|| runtime::wake(request)).await,
        PolicyResolve | PolicySet | PolicyList => heap_future(|| runtime::policy(request)).await,
        ProjectResolve => heap_future(|| runtime::project_resolve(request)).await,
        ProjectFolderCheck | ProjectFolderHold => {
            heap_future(|| {
                crate::project_folder::serve(
                    &request.state,
                    request.route_context.as_ref(),
                    &request.envelope.method,
                    request.envelope.params,
                )
            })
            .await
        }
        WindowCheck => heap_future(|| runtime::window_check(request)).await,
        PageBundle => heap_future(|| runtime::page_bundle(request)).await,
        SessionUserCommand | SessionUserCommandStatus => {
            heap_future(|| runtime::user_command(request)).await
        }
        HarnessCapabilities
        | WorkStatus
        | DiagnosticsWritesCensus
        | DiagnosticsFindings
        | AgentDetails
        | WorkerRoles
        | AgentOpenWork
        | WorkRow
        | AgentPersonaChoices
        | AttributionRead
        | WorkerDescribe
        | ScopeDescribeAgent
        | WorkGraph
        | WorkScoreReport
        | PeerThread
        | PresenceDeliveryGet
        | RunnerHeadLocate
        | StoreVacuum
        | ObserveRecentRuns
        | WorkSettle
        | WorkRestamp
        | WorkRescore
        | WorkIntegrate
        | WorkListScoped
        | WorkRenderScopedList
        | WorkRenderShow
        | WorkRenderValue
        | WorkResolveAlias
        | WorkShowComposite
        | WorkUnblock => heap_future(|| runtime::manager(op, request)).await,
        ManagerLaunch
        | ManagerDiscard
        | ManagerCancel
        | ManagerResume
        | ManagerAdoptOperatorLaunch
        | ManagerGetTask
        | ManagerListTasksForParent
        | ManagerPause
        | ManagerPrompt
        | ManagerRetryQueuedLaunch
        | AthenaListConsults
        | AthenaCancel
        | AthenaPause
        | AthenaResume
        | AthenaCancelView
        | AthenaConsult
        | AthenaGetConsult
        | AthenaRenderView => heap_future(|| runtime::manager(op, request)).await,
        #[cfg(feature = "test-support")]
        ManagerStatus | ManagerTaskState | ManagerGateEval | ManagerRunSweep
        | ManagerRunInboxPass | ManagerForceState | ManagerGetIntent => {
            heap_future(|| runtime::manager(op, request)).await
        }
        // These rows are unpublished, so only core's tools can reach them.
        AskGetActiveForTask
        | AskPromptCampaign
        | GatherCancel
        | GatherWaitStatus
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
        | RoomsWaitStep
        | WorkCampaignView
        | WorkCancelCampaignItem
        | WorkGet
        | WorkRearmSlice
        | WorkRenderPrompt
        | WorkRenderWait
        | WorkSetStatus
        | WorkStampMerged => request.unknown().await,

        // Store-backed operations and compatibility paths.
        RoomsCreate | RoomsInvite | RoomsJoin | RoomsLeave | RoomsRemove | RoomsPost
        | RoomsSignal | RoomsAdjourn | RoomsAck | RoomsMarkRead | RoomsRepair
        | RoomsDismissRejected | RoomsRead | RoomsReadForUser | RoomsList | RoomsListForUser => {
            heap_future(|| store::rooms(request, op)).await
        }
        BoardState | BoardVersions => heap_future(|| store::board_read(request, op)).await,
        ArtifactStat | ArtifactReadRange => {
            heap_future(|| store::artifact_range(request, op)).await
        }
        AttachmentBegin | AttachmentAppend | AttachmentStatus | AttachmentCommit => {
            heap_future(|| store::serve(request, op, StoreOp::Upload)).await
        }
        PeerEnqueueMessage => heap_future(|| store::serve(request, op, StoreOp::Peer)).await,
        BoardUpdate => heap_future(|| store::serve(request, op, StoreOp::BoardUpdate)).await,
        WorkCreate
        | WorkExecutions
        | ArtifactCreate
        | ArtifactAppend
        | ArtifactSeal
        | ArtifactRead
        | ArtifactGet
        | AskRecord
        | AskGet
        | AskAttachmentContent
        | AskRequestClarification
        | AskListPendingForUser
        | AskPersistAnswer
        | AskResolveUserAsk
        | AskResolveUserAskChecked
        | NoticeList
        | NoticeRead
        | NoticeDismiss
        | NoticeMute
        | NoticeUnmute
        | BoardPost
        | BoardRetire
        | BoardRegisterPrimary
        | BoardRender
        | RoleDescribe => heap_future(|| store::serve(request, op, StoreOp::Compatibility)).await,
        AwaitedWorkOpen | AwaitedWorkFinish | AwaitedWorkProgress | AwaitedWorkCancel
        | AwaitedWorkSync | AwaitedWorkList | WorkerEscapeRequest | WorkerEscapeWait
        | WorkerEscapeCancel => {
            heap_future(|| store::serve(request, op, StoreOp::Compatibility)).await
        }
        PushConfirmationWaiting
        | PushConfirmationEnded
        | SessionDescribe
        | ImportStart
        | ImportStatus
        | ImportList
        | ImportWatch
        | ImportRetry
        | FleetBoardItem
        | FleetWaitsOn
        | FleetWorkspaceRead => {
            heap_future(|| store::serve(request, op, StoreOp::Compatibility)).await
        }
    }
}

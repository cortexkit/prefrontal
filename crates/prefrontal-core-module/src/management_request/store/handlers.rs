use std::path::Path;

use prefrontal_core::attestation::VerifiedWords;
use prefrontal_core_module::artifacts_v2;
use prefrontal_core_module::work_output_render;
use serde_json::Value;

use crate::agent_registry_ops::{RegistryOpError, WorkspacePeerRoster};
use crate::dispatch::{
    self,
    ask::{self, AskDispatchContext},
    board, peer_messages, rooms, work_graph, OpError, RoomDispatchResult, RoomHintRetire,
    RouteBindingSnapshot,
};
use crate::operations::Op;
use crate::{ManagerRuntime, SharedStore};

#[derive(Default)]
pub(crate) struct StoreContext<'a> {
    pub(crate) route_project_root: Option<&'a Path>,
    pub(crate) principal: Option<&'a str>,
    pub(crate) route_binding: Option<&'a RouteBindingSnapshot>,
    pub(crate) workspace_roster: Option<&'a Result<WorkspacePeerRoster, RegistryOpError>>,
    pub(crate) workspace_peer: Option<peer_messages::WorkspacePeer<'a>>,
    pub(crate) operator_app: bool,
    pub(crate) verified: &'a [VerifiedWords],
    pub(crate) ask: Option<AskDispatchContext<'a>>,
    pub(crate) asker_dismiss_tool: bool,
    #[cfg(test)]
    pub(crate) unbound_ask_for_test: bool,
    pub(crate) manager: Option<&'a ManagerRuntime>,
    pub(crate) room_last_route: Option<&'a str>,
    pub(crate) room_retire_hint: Option<&'a mut Option<RoomHintRetire>>,
    pub(crate) board_agent_tool: bool,
    pub(crate) board_admissions: Option<&'a prefrontal_core_store::fleet_waits::Admissions>,
    pub(crate) attachment_payload: Option<&'a [u8]>,
    pub(crate) artifact_maker: Option<(&'a artifacts_v2::ArtifactCaller, &'a str)>,
}

pub(crate) fn call(
    op: Op,
    params: Value,
    store: &SharedStore,
    context: StoreContext<'_>,
) -> Result<Value, OpError> {
    use prefrontal_base::attachments::commands as uploads;
    use prefrontal_base::notice_app;
    use prefrontal_core_module::reviews;
    use Op::*;

    let ask_route = || ask::route(&context);
    let now = || crate::now_ms() as i64;
    match op {
        ReviewCreate => reviews::serve_create(&params, store, now()).map_err(review_error),
        ReviewRound => reviews::serve_round(&params, store, now()).map_err(review_error),
        ReviewRespond => reviews::serve_respond(&params, store, now()).map_err(review_error),
        ReviewSetState => reviews::serve_set_state(&params, store, now()).map_err(review_error),
        ReviewGet => reviews::serve_get(&params, store).map_err(review_error),
        ReviewList => reviews::serve_list(&params, store).map_err(review_error),
        ReviewWatch => reviews::serve_watch(&params, store).map_err(review_error),
        ReviewDiff => reviews::serve_diff(&params, store).map_err(review_error),
        NoticeList => notice_app::list(store, &params, now()).map_err(notice_error),
        NoticeRead => notice_app::read(store, &params, now()).map_err(notice_error),
        NoticeDismiss => notice_app::dismiss(store, &params, now()).map_err(notice_error),
        NoticeMute => notice_app::mute(store, &params, now()).map_err(notice_error),
        NoticeUnmute => notice_app::unmute(store, &params).map_err(notice_error),
        ArtifactCreate => crate::artifact_routes::with_access(store, &context, false, |access| {
            artifacts_v2::create_artifact(params, store, access)
        }),
        ArtifactAppend => crate::artifact_routes::with_access(store, &context, false, |access| {
            artifacts_v2::append_artifact(params, store, access)
        }),
        ArtifactSeal => crate::artifact_routes::with_access(store, &context, false, |access| {
            artifacts_v2::seal_artifact(params, store, access)
        }),
        ArtifactRead => crate::artifact_routes::with_access(store, &context, true, |access| {
            artifacts_v2::read_artifact_content(params, store, access)
        }),
        ArtifactGet => crate::artifact_routes::with_access(store, &context, true, |access| {
            artifacts_v2::get_artifact(params, store, access)
        }),
        HarnessCapabilities => {
            prefrontal_core_module::harness_controls::capabilities(params, store).map_err(|error| {
                OpError {
                    detail: None,
                    code: error.code,
                    message: error.message,
                    retry_after_ms: None,
                }
            })
        }
        AttachmentBegin => uploads::begin_upload(params, store)
            .map_err(|error| upload_error(error, context.operator_app)),
        AttachmentAppend => uploads::append_upload(params, context.attachment_payload, store)
            .map_err(|error| upload_error(error, context.operator_app)),
        AttachmentStatus => uploads::upload_status(params, store)
            .map_err(|error| upload_error(error, context.operator_app)),
        AttachmentCommit => uploads::commit_upload(params, store)
            .map_err(|error| upload_error(error, context.operator_app)),
        BoardUpdate => board::update_with_fleet_waits(
            params,
            store,
            context.board_agent_tool,
            context.board_admissions,
        ),
        BoardState => board::state(params, store),
        BoardVersions => board::agent_versions(&params, store),
        BoardPost => board::post(params, store),
        BoardRetire => board::retire(params, store),
        BoardRegisterPrimary => board::register_primary(params, store),
        BoardRender => board::render_with_fleet_waits(params, store, context.board_admissions),
        BoardVersionsWatch => Err(unknown(op)),
        RoomsCreate => room_reply(
            rooms::create(params, store, &context),
            context.room_retire_hint,
        ),
        RoomsInvite => room_reply(
            rooms::invite(params, store, &context),
            context.room_retire_hint,
        ),
        RoomsJoin => room_reply(
            rooms::join(params, store, &context),
            context.room_retire_hint,
        ),
        RoomsLeave => room_reply(
            rooms::leave(params, store, &context),
            context.room_retire_hint,
        ),
        RoomsRemove => room_reply(
            rooms::remove(params, store, &context),
            context.room_retire_hint,
        ),
        RoomsPost => room_reply(
            rooms::post(params, store, &context),
            context.room_retire_hint,
        ),
        RoomsSignal => room_reply(
            rooms::signal(params, store, &context),
            context.room_retire_hint,
        ),
        RoomsAdjourn => room_reply(
            rooms::adjourn(params, store, &context),
            context.room_retire_hint,
        ),
        RoomsAck => room_reply(
            rooms::ack(params, store, &context),
            context.room_retire_hint,
        ),
        RoomsMarkRead => room_reply(
            rooms::mark_read(params, store, &context),
            context.room_retire_hint,
        ),
        RoomsRepair => room_reply(
            rooms::repair(params, store, &context),
            context.room_retire_hint,
        ),
        RoomsDismissRejected => room_reply(
            rooms::dismiss_rejected(params, store, &context),
            context.room_retire_hint,
        ),
        RoomsRead => room_reply(
            rooms::read(params, store, &context),
            context.room_retire_hint,
        ),
        RoomsReadForUser => room_reply(
            rooms::read_for_user(params, store, &context),
            context.room_retire_hint,
        ),
        RoomsList => room_reply(
            rooms::list(params, store, &context),
            context.room_retire_hint,
        ),
        RoomsListForUser => room_reply(
            rooms::list_for_user(params, store, &context),
            context.room_retire_hint,
        ),
        RoomsRsvp => room_reply(
            rooms::rsvp(params, store, &context),
            context.room_retire_hint,
        ),
        RoomsEnter => room_reply(
            rooms::enter(params, store, &context),
            context.room_retire_hint,
        ),
        RoomsPollOpen => room_reply(
            rooms::poll_open(params, store, &context),
            context.room_retire_hint,
        ),
        RoomsPollVote => room_reply(
            rooms::poll_vote(params, store, &context),
            context.room_retire_hint,
        ),
        RoomsPollClose => room_reply(
            rooms::poll_close(params, store, &context),
            context.room_retire_hint,
        ),
        RoomsGrantStage => room_reply(
            rooms::grant_stage(params, store, &context),
            context.room_retire_hint,
        ),
        RoomsReleaseStage => room_reply(
            rooms::release_stage(params, store, &context),
            context.room_retire_hint,
        ),
        RoomsAgendaAdvance => room_reply(
            rooms::agenda_advance(params, store, &context),
            context.room_retire_hint,
        ),
        RoomsTool => room_reply(
            rooms::tool(params, store, &context),
            context.room_retire_hint,
        ),
        RoomsWaitStep => room_reply(
            rooms::wait_step(params, store, &context),
            context.room_retire_hint,
        ),
        RoomsWatchForUser | RoomsPostsWatch => Err(unknown(op)),
        AskRecord => ask::record(params, store, ask_route()?),
        AskGet => ask::get(params, store, ask_route()?),
        AskAttachmentContent => ask::attachment_content(params, store, ask_route()?),
        AskRequestClarification => ask::request_clarification(params, store, ask_route()?),
        AskListPendingForUser => ask::list_pending_for_user(params, store, ask_route()?),
        AskPersistAnswer => ask::persist_answer(params, store, ask_route()?),
        AskResolveUserAsk if context.asker_dismiss_tool => {
            ask::dismiss_user_ask_from_tool(params, store, ask_route()?)
        }
        AskResolveUserAsk => ask::resolve_user_ask(params, store, ask_route()?),
        AskResolveUserAskChecked => ask::resolve_user_ask_checked(params, store, ask_route()?),
        AskGetActiveForTask => ask::get_active_for_task(params, store, ask_route()?),
        AskPromptCampaign => ask::prompt_campaign(params, store, ask_route()?),
        AskAppendContext => ask::append_context(params, store, ask_route()?),
        AskUpdateUserAsk => ask::update_user_ask(params, store, ask_route()?),
        AskSupervisorAnswer => ask::supervisor_answer(params, store, ask_route()?),
        AskSupervisorEscalate => ask::supervisor_escalate(params, store, ask_route()?),
        AskKeepForLater | AskReopen | AskWatchPendingForUser => Err(unknown(op)),
        AskRender => prefrontal_base::ask_render::render(&params).map_err(|error| OpError {
            detail: None,
            code: error.code,
            message: error.message,
            retry_after_ms: None,
        }),
        PeerEnqueueMessage => peer_messages::enqueue_message(params, store, &context),
        PeerListPeers => peer_messages::list_peers(params, store, &context),
        PeerListInbox => peer_messages::list_inbox(params, store, &context),
        PeerCountInbox => peer_messages::count_inbox(params, store, &context),
        PeerGetInboxMessage => peer_messages::get_inbox_message(params, store, &context),
        PeerMarkRead => peer_messages::mark_read(params, store, &context),
        PeerDiscardMessage => peer_messages::discard_message(params, store, &context),
        PeerThread => Err(unknown(op)),
        PeerRender => prefrontal_base::peer_render::render(&params).map_err(|error| OpError {
            detail: None,
            code: error.code,
            message: error.message,
            retry_after_ms: None,
        }),
        WorkCreate => work_graph::create(params, store, context.route_project_root),
        WorkGet => work_graph::get(params, store),
        WorkSetStatus => work_graph::set_status(params, store),
        WorkCancelCampaignItem => work_graph::cancel_campaign_item(params, store),
        WorkStampMerged => work_graph::stamp_merged(params, store),
        WorkExecutions => work_graph::executions(params, store),
        WorkCampaignView => {
            work_graph::campaign_view_op(&params, store, context.route_project_root)
        }
        WorkResolveAlias => {
            work_graph::resolve_alias_op(&params, store, context.route_project_root)
        }
        WorkRearmSlice => match context.manager {
            Some(manager) => {
                dispatch::dispatch_slice_rearm(params, store, context.route_project_root, manager)
            }
            #[cfg(test)]
            None => work_graph::rearm::rearm_slice(
                params,
                store,
                context.route_project_root,
                &Default::default(),
            ),
            #[cfg(not(test))]
            None => Err(unknown(op)),
        },
        WorkRenderWait => work_output_render::render_wait(&params).map_err(render_error),
        WorkRenderPrompt => {
            work_output_render::render_prompt_with_store(&params, store).map_err(render_error)
        }
        WorkStatus | WorkerRoles | WorkRow | WorkerDescribe | WorkGraph | WorkScoreReport
        | WorkUnsettled | WorkerEscapeRequest | WorkerEscapeWait | WorkerEscapeCancel
        | WorkGraphWatch | WorkerControl | WorkerControlState | WorkSettle | WorkRestamp
        | WorkRescore | WorkIntegrate | WorkListScoped | WorkRenderScopedList | WorkRenderShow
        | WorkRenderValue | WorkShowComposite | WorkUnblock => Err(unknown(op)),
        #[cfg(feature = "test-support")]
        ManagerStatus => Err(unknown(op)),
        #[cfg(feature = "test-support")]
        ManagerTaskState => Err(unknown(op)),
        #[cfg(feature = "test-support")]
        ManagerGateEval => Err(unknown(op)),
        #[cfg(feature = "test-support")]
        ManagerRunSweep => Err(unknown(op)),
        #[cfg(feature = "test-support")]
        ManagerRunInboxPass => Err(unknown(op)),
        #[cfg(feature = "test-support")]
        ManagerForceState => Err(unknown(op)),
        #[cfg(feature = "test-support")]
        ManagerGetIntent => Err(unknown(op)),
        #[cfg(feature = "heap-profile")]
        DebugHeapProfile => Err(unknown(op)),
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
        | ArtifactListForUser
        | ReviewListForUser
        | ArtifactStat
        | ArtifactReadRange
        | WakeCreate
        | PolicyResolve
        | PolicySet
        | PolicyList
        | StoreVacuum
        | WindowCheck
        | FleetStatus
        | AwaitedWorkApprovals
        | CodemodeRunScopeOpen
        | CodemodeRunScopeClose
        | DiagnosticsWritesCensus
        | DiagnosticsFindings
        | DiagnosticsMemory
        | AgentDetails
        | AgentOpenWork
        | AgentPersonaChoices
        | AgentSetPersona
        | AttributionRead
        | PersonaWorkspaceDocument
        | ScopeDescribeAgent
        | PresenceDeliveryGet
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
        | RunnerHeadLocate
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
        | AgentFacts
        | ProjectResolve
        | ProjectFolderCheck
        | ProjectFolderHold
        | SessionNotice
        | ManagerLaunch
        | ManagerDiscard
        | ManagerCancel
        | ManagerResume
        | SessionUserCommand
        | SessionUserCommandStatus
        | AthenaListConsults
        | AthenaCancel
        | AthenaPause
        | AthenaResume
        | ObserveRecentRuns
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
        | FleetStatusWatch
        | AwaitedWorkApprovalsWatch
        | AgentSwitchStatusWatch
        | AgentConfigurationWatch
        | NoticeWatch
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
        | RestoreHere
        | RestoreHereSince
        | SessionSetPersonas
        | SessionSetModel
        | SessionModelChangeCosts
        | QuickSessionFolder
        | AgentChatSwitches
        | AgentSleep
        | AgentPersonWrote
        | CommandsDescribe
        | CommandsPreview
        | CommandsRun
        | ChatKeptPartDrop
        | SessionDescribe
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
        | AthenaCancelView
        | AthenaConsult
        | AthenaGetConsult
        | AthenaRenderView
        | ManagerAdoptOperatorLaunch
        | ManagerGetTask
        | ManagerListTasksForParent
        | ManagerPause
        | ManagerPrompt
        | ManagerRetryQueuedLaunch
        | GatherCancel
        | GatherWaitStatus => Err(unknown(op)),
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
        | AgentImport => {
            #[cfg(test)]
            if context.unbound_ask_for_test {
                return crate::agent_registry_ops::dispatch(op.row().name, params, store).map_err(
                    |error| OpError {
                        detail: None,
                        code: error.code,
                        message: error.message,
                        retry_after_ms: None,
                    },
                );
            }
            Err(unknown(op))
        }
    }
}

fn render_error(error: work_output_render::RenderError) -> OpError {
    OpError {
        detail: None,
        code: error.code,
        message: error.message,
        retry_after_ms: None,
    }
}

fn unknown(op: Op) -> OpError {
    OpError {
        detail: None,
        code: "unknown_method",
        message: format!("unknown method '{}'", op.row().name),
        retry_after_ms: None,
    }
}

fn notice_error(error: subc_protocol::ErrorBody) -> OpError {
    OpError {
        detail: None,
        code: match error.code.as_str() {
            "notice.not_found" => "notice.not_found",
            "notice.mute_invalid" => "notice.mute_invalid",
            "notice.cursor_invalid" => "notice.cursor_invalid",
            "invalid_params" => "invalid_params",
            _ => "store_error",
        },
        message: error.message,
        retry_after_ms: None,
    }
}

pub(crate) fn review_error(error: prefrontal_core_module::reviews::ReviewError) -> OpError {
    OpError {
        detail: error.detail,
        code: error.code,
        message: error.message,
        retry_after_ms: None,
    }
}

fn upload_error(
    error: prefrontal_base::attachments::AttachmentOpError,
    operator_app: bool,
) -> OpError {
    OpError {
        detail: error
            .max_bytes
            .filter(|_| operator_app)
            .map(|most| serde_json::json!({"most": most})),
        code: error.code,
        message: error.message,
        retry_after_ms: None,
    }
}

fn room_reply(
    reply: Result<RoomDispatchResult, OpError>,
    hint: Option<&mut Option<RoomHintRetire>>,
) -> Result<Value, OpError> {
    let reply = reply?;
    if let Some(hint) = hint {
        *hint = reply.retire_hint;
    }
    Ok(reply.value)
}

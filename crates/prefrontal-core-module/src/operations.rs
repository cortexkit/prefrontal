//! Management operations and the facts declared about them. Dispatch still owns
//! the caller checks that need request parameters or store state.

use std::collections::HashMap;
use std::sync::OnceLock;

use subc_protocol::manifest::{ManagementOperationKind, OperationDelivery};

mod declarations;
pub(crate) use declarations::*;

pub(crate) struct Row {
    pub name: &'static str,
    pub kind: &'static ManagementOperationKind,
    pub description: Option<&'static str>,
    pub shown: Option<Shown>,
    pub requires: &'static [Op],
    pub paired: Paired,
    /// Included in the automatic read-only share with paired computers.
    pub peer_share: bool,
    pub delivery: Option<&'static OperationDelivery>,
    pub stream: bool,
    pub max_request_bytes: Option<u64>,
    pub confirm: Confirm,
    pub flow: Flow,
    pub terminal: Terminal,
    // The wire test checks calls from a local program without a scope or app stamp.
    #[cfg_attr(not(test), allow(dead_code))]
    pub plain: Option<&'static str>,
    pub published: bool,
    pub through: Through,
    pub room_params: Option<&'static [&'static str]>,
}

/// How far a request goes through the common management checks. A handler can
/// still make its own caller checks; watches, for example, use the read's gates.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Through {
    Nothing,
    Breaker,
    Settings,
    PlainWrites,
    Admission,
    /// Includes the confirmation card, if the call requires one.
    All,
}

pub(crate) struct Shown {
    pub title: &'static str,
    pub group: Group,
    pub position: usize,
}

impl Shown {
    const fn new(title: &'static str, group: Group, position: usize) -> Self {
        Self {
            title,
            group,
            position,
        }
    }
}

// Positions keep the order of the separately published permission, confirmation,
// and flow lists; those orders need not match the management surface.
pub(crate) enum Paired {
    No,
    Phone(usize),
    App(usize),
    AppAndPhone(usize),
}

impl Paired {
    pub(crate) fn declaration(&self) -> Option<(usize, &'static [&'static str])> {
        match *self {
            Self::No => None,
            Self::Phone(position) => Some((position, &["phone"])),
            Self::App(position) => Some((position, &["app"])),
            Self::AppAndPhone(position) => Some((position, &["app", "phone"])),
        }
    }
}

pub(crate) enum Confirm {
    No,
    Prompt(usize),
    Routine(usize),
}

impl Confirm {
    fn position(&self) -> Option<usize> {
        match *self {
            Self::No => None,
            Self::Prompt(position) | Self::Routine(position) => Some(position),
        }
    }
}

pub(crate) enum Flow {
    No,
    Direct(usize),
    BasalSink(usize),
}

impl Flow {
    pub(crate) fn admits(&self, basal_management: bool) -> bool {
        match self {
            Self::No => false,
            Self::Direct(_) => true,
            Self::BasalSink(_) => basal_management,
        }
    }

    fn position(&self) -> Option<usize> {
        match *self {
            Self::No => None,
            Self::Direct(position) | Self::BasalSink(position) => Some(position),
        }
    }
}

pub(crate) enum Terminal {
    AppOnly,
    ManagerAppOnly,
    /// The terminal and plain-connection gates defer to the handler.
    Served,
    NoPlainWrite,
    UserDnd,
    AwaitedApprovals,
}

impl Terminal {
    pub(crate) fn requires_app(&self) -> bool {
        matches!(self, Self::AppOnly | Self::ManagerAppOnly)
    }
}

impl Row {
    pub(crate) fn breaker_allows(&self) -> bool {
        self.published && matches!(self.kind, ManagementOperationKind::Query)
    }
}

static QUERY: ManagementOperationKind = ManagementOperationKind::Query;
static MUTATE: ManagementOperationKind = ManagementOperationKind::Mutate;
static WATCH: OperationDelivery = OperationDelivery::WATCH;

const fn query(name: &'static str) -> Row {
    Row {
        name,
        kind: &QUERY,
        description: None,
        shown: None,
        requires: &[],
        paired: Paired::No,
        peer_share: false,
        delivery: None,
        stream: false,
        max_request_bytes: None,
        confirm: Confirm::No,
        flow: Flow::No,
        terminal: Terminal::AppOnly,
        plain: None,
        published: true,
        through: Through::All,
        room_params: None,
    }
}

const fn mutate(name: &'static str) -> Row {
    Row {
        kind: &MUTATE,
        ..query(name)
    }
}

macro_rules! operations {
    ($($(#[$attr:meta])* $variant:ident => $row:path,)*) => {
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
        pub(crate) enum Op {
            $($(#[$attr])* $variant,)*
        }

        impl Op {
            pub(crate) const ALL: &'static [Op] = &[$($(#[$attr])* Self::$variant,)*];

            pub(crate) fn row(self) -> &'static Row {
                match self {
                    $($(#[$attr])* Self::$variant => &$row,)*
                }
            }
        }
    };
}

// The management surface has a published order independent of the family files.
mod agent;
mod artifact;
mod ask;
mod athena;
mod awaited_work;
mod board;
mod commands;
mod fleet;
mod import;
mod mail_notice;
mod manager;
mod notice;
mod other;
mod persona;
mod plain;
mod review;
mod rooms;
mod runner_head;
mod session;
mod sink;
mod work;
mod worker;

operations! {
    AgentHire => agent::AGENT_HIRE,
    PersonaSave => persona::PERSONA_SAVE,
    PersonaSaveForAgent => persona::PERSONA_SAVE_FOR_AGENT,
    PersonaDelete => persona::PERSONA_DELETE,
    PersonaRequestStatus => persona::PERSONA_REQUEST_STATUS,
    PersonaRead => persona::PERSONA_READ,
    PersonaList => persona::PERSONA_LIST,
    PersonaPreview => persona::PERSONA_PREVIEW,
    PersonaPublishPrepare => persona::PERSONA_PUBLISH_PREPARE,
    AgentSetPurpose => agent::AGENT_SET_PURPOSE,
    AgentSetSupervisor => agent::AGENT_SET_SUPERVISOR,
    AgentCreate => agent::AGENT_CREATE,
    AgentResolve => agent::AGENT_RESOLVE,
    AgentResolveName => agent::AGENT_RESOLVE_NAME,
    AgentList => agent::AGENT_LIST,
    AgentAvatarRead => agent::AGENT_AVATAR_READ,
    AgentPeerRoster => agent::AGENT_PEER_ROSTER,
    AgentDeliver => agent::AGENT_DELIVER,
    AgentRename => agent::AGENT_RENAME,
    AgentUpdateTag => agent::AGENT_UPDATE_TAG,
    AgentSetLabels => agent::AGENT_SET_LABELS,
    AgentSetAvatar => agent::AGENT_SET_AVATAR,
    AgentSetGithubIdentity => agent::AGENT_SET_GITHUB_IDENTITY,
    AgentGithubIdentity => agent::AGENT_GITHUB_IDENTITY,
    AgentDispose => agent::AGENT_DISPOSE,
    AgentMerge => agent::AGENT_MERGE,
    AgentImport => agent::AGENT_IMPORT,
    WorkCreate => work::WORK_CREATE,
    WorkExecutions => work::WORK_EXECUTIONS,
    AttachmentBegin => other::ATTACHMENT_BEGIN,
    AttachmentAppend => other::ATTACHMENT_APPEND,
    AttachmentStatus => other::ATTACHMENT_STATUS,
    AttachmentCommit => other::ATTACHMENT_COMMIT,
    ArtifactCreate => artifact::ARTIFACT_CREATE,
    ArtifactAppend => artifact::ARTIFACT_APPEND,
    ArtifactSeal => artifact::ARTIFACT_SEAL,
    ArtifactRead => artifact::ARTIFACT_READ,
    ArtifactGet => artifact::ARTIFACT_GET,
    ArtifactListForUser => artifact::ARTIFACT_LIST_FOR_USER,
    ReviewListForUser => review::REVIEW_LIST_FOR_USER,
    ArtifactStat => artifact::ARTIFACT_STAT,
    ArtifactReadRange => artifact::ARTIFACT_READ_RANGE,
    HarnessCapabilities => other::HARNESS_CAPABILITIES,
    PeerEnqueueMessage => other::PEER_ENQUEUE_MESSAGE,
    AskRecord => ask::ASK_RECORD,
    AskGet => ask::ASK_GET,
    AskAttachmentContent => ask::ASK_ATTACHMENT_CONTENT,
    AskRequestClarification => ask::ASK_REQUEST_CLARIFICATION,
    AskListPendingForUser => ask::ASK_LIST_PENDING_FOR_USER,
    AskPersistAnswer => ask::ASK_PERSIST_ANSWER,
    AskKeepForLater => ask::ASK_KEEP_FOR_LATER,
    AskReopen => ask::ASK_REOPEN,
    AskResolveUserAsk => ask::ASK_RESOLVE_USER_ASK,
    AskResolveUserAskChecked => ask::ASK_RESOLVE_USER_ASK_CHECKED,
    NoticeList => notice::NOTICE_LIST,
    NoticeRead => notice::NOTICE_READ,
    NoticeDismiss => notice::NOTICE_DISMISS,
    NoticeMute => notice::NOTICE_MUTE,
    NoticeUnmute => notice::NOTICE_UNMUTE,
    BoardPost => board::BOARD_POST,
    BoardRetire => board::BOARD_RETIRE,
    BoardUpdate => board::BOARD_UPDATE,
    BoardState => board::BOARD_STATE,
    BoardVersions => board::BOARD_VERSIONS,
    BoardRegisterPrimary => board::BOARD_REGISTER_PRIMARY,
    BoardRender => board::BOARD_RENDER,
    RoomsCreate => rooms::ROOMS_CREATE,
    RoomsInvite => rooms::ROOMS_INVITE,
    RoomsJoin => rooms::ROOMS_JOIN,
    RoomsLeave => rooms::ROOMS_LEAVE,
    RoomsRemove => rooms::ROOMS_REMOVE,
    RoomsPost => rooms::ROOMS_POST,
    RoomsSignal => rooms::ROOMS_SIGNAL,
    RoomsAdjourn => rooms::ROOMS_ADJOURN,
    RoomsAck => rooms::ROOMS_ACK,
    RoomsMarkRead => rooms::ROOMS_MARK_READ,
    RoomsRepair => rooms::ROOMS_REPAIR,
    RoomsDismissRejected => rooms::ROOMS_DISMISS_REJECTED,
    RoomsRead => rooms::ROOMS_READ,
    RoomsReadForUser => rooms::ROOMS_READ_FOR_USER,
    RoomsList => rooms::ROOMS_LIST,
    RoomsListForUser => rooms::ROOMS_LIST_FOR_USER,
    ReviewCreate => review::REVIEW_CREATE,
    ReviewRound => review::REVIEW_ROUND,
    ReviewRespond => review::REVIEW_RESPOND,
    ReviewSetState => review::REVIEW_SET_STATE,
    ReviewGet => review::REVIEW_GET,
    ReviewList => review::REVIEW_LIST,
    ReviewWatch => review::REVIEW_WATCH,
    ReviewDiff => review::REVIEW_DIFF,
    WakeCreate => other::WAKE_CREATE,
    PolicyResolve => other::POLICY_RESOLVE,
    PolicySet => other::POLICY_SET,
    PolicyList => other::POLICY_LIST,
    StoreVacuum => other::STORE_VACUUM,
    WindowCheck => other::WINDOW_CHECK,
    FleetStatus => fleet::FLEET_STATUS,
    AwaitedWorkApprovals => awaited_work::AWAITED_WORK_APPROVALS,
    CodemodeRunScopeOpen => other::CODEMODE_RUN_SCOPE_OPEN,
    CodemodeRunScopeClose => other::CODEMODE_RUN_SCOPE_CLOSE,
    DiagnosticsWritesCensus => other::DIAGNOSTICS_WRITES_CENSUS,
    DiagnosticsFindings => other::DIAGNOSTICS_FINDINGS,
    DiagnosticsMemory => other::DIAGNOSTICS_MEMORY,
    WorkStatus => work::WORK_STATUS,
    AgentDetails => agent::AGENT_DETAILS,
    WorkerRoles => worker::WORKER_ROLES,
    AgentOpenWork => agent::AGENT_OPEN_WORK,
    WorkRow => work::WORK_ROW,
    AgentPersonaChoices => agent::AGENT_PERSONA_CHOICES,
    AgentSetPersona => agent::AGENT_SET_PERSONA,
    AttributionRead => other::ATTRIBUTION_READ,
    PersonaWorkspaceDocument => persona::PERSONA_WORKSPACE_DOCUMENT,
    WorkerDescribe => worker::WORKER_DESCRIBE,
    ScopeDescribeAgent => other::SCOPE_DESCRIBE_AGENT,
    WorkGraph => work::WORK_GRAPH,
    WorkScoreReport => work::WORK_SCORE_REPORT,
    PeerThread => other::PEER_THREAD,
    PresenceDeliveryGet => other::PRESENCE_DELIVERY_GET,
    PageBundle => other::PAGE_BUNDLE,
    EventsGet => other::EVENTS_GET,
    DeliveryReceipt => other::DELIVERY_RECEIPT,
    RunnerHeadAdopt => runner_head::RUNNER_HEAD_ADOPT,
    RunnerHeadPrepare => runner_head::RUNNER_HEAD_PREPARE,
    RunnerHeadStart => runner_head::RUNNER_HEAD_START,
    RunnerHeadFreshSession => runner_head::RUNNER_HEAD_FRESH_SESSION,
    RunnerHeadImportHistory => runner_head::RUNNER_HEAD_IMPORT_HISTORY,
    RunnerHeadInstallView => runner_head::RUNNER_HEAD_INSTALL_VIEW,
    RunnerHeadRelease => runner_head::RUNNER_HEAD_RELEASE,
    RunnerHeadAttach => runner_head::RUNNER_HEAD_ATTACH,
    RunnerHeadRefresh => runner_head::RUNNER_HEAD_REFRESH,
    RunnerHeadRefetchAll => runner_head::RUNNER_HEAD_REFETCH_ALL,
    RunnerHeadSetModel => runner_head::RUNNER_HEAD_SET_MODEL,
    HeadReaderGrant => other::HEAD_READER_GRANT,
    HeadReaderEnd => other::HEAD_READER_END,
    HeadReaderList => other::HEAD_READER_LIST,
    HeadReaderBoard => other::HEAD_READER_BOARD,
    RunnerHeadFlush => runner_head::RUNNER_HEAD_FLUSH,
    RunnerHeadPendingChanges => runner_head::RUNNER_HEAD_PENDING_CHANGES,
    RunnerHeadModelChangeCosts => runner_head::RUNNER_HEAD_MODEL_CHANGE_COSTS,
    RunnerHeadLocate => runner_head::RUNNER_HEAD_LOCATE,
    RunnerHeadStatus => runner_head::RUNNER_HEAD_STATUS,
    SinkDigest => sink::SINK_DIGEST,
    SinkStatus => sink::SINK_STATUS,
    SinkNoticeSend => sink::SINK_NOTICE_SEND,
    SinkNoticeResolve => sink::SINK_NOTICE_RESOLVE,
    NoticePost => notice::NOTICE_POST,
    NoticeResolve => notice::NOTICE_RESOLVE,
    SinkBoard => sink::SINK_BOARD,
    SinkRoomPost => sink::SINK_ROOM_POST,
    SinkWaitResolve => sink::SINK_WAIT_RESOLVE,
    MailNoticeSubmit => mail_notice::SUBMIT,
    MailNoticeWithdraw => mail_notice::WITHDRAW,
    MailNoticeRead => mail_notice::READ,
    MailNoticeClose => mail_notice::CLOSE,
    BoardRead => board::BOARD_READ,
    BoardWaitsOnMe => board::BOARD_WAITS_ON_ME,
    BoardReportsCheckIn => board::BOARD_REPORTS_CHECK_IN,
    WorkUnsettled => work::WORK_UNSETTLED,
    AgentFacts => agent::AGENT_FACTS,
    ProjectResolve => other::PROJECT_RESOLVE,
    ProjectFolderCheck => other::PROJECT_FOLDER_CHECK,
    ProjectFolderHold => other::PROJECT_FOLDER_HOLD,
    RestoreHere => other::RESTORE_HERE,
    RestoreHereSince => other::RESTORE_HERE_SINCE,
    SessionNotice => session::SESSION_NOTICE,
    ManagerLaunch => manager::MANAGER_LAUNCH,
    ManagerDiscard => manager::MANAGER_DISCARD,
    ManagerCancel => manager::MANAGER_CANCEL,
    ManagerResume => manager::MANAGER_RESUME,
    SessionUserCommand => session::SESSION_USER_COMMAND,
    SessionUserCommandStatus => session::SESSION_USER_COMMAND_STATUS,
    AthenaListConsults => athena::ATHENA_LIST_CONSULTS,
    AthenaCancel => athena::ATHENA_CANCEL,
    AthenaPause => athena::ATHENA_PAUSE,
    AthenaResume => athena::ATHENA_RESUME,
    ObserveRecentRuns => other::OBSERVE_RECENT_RUNS,
    PersonaRender => persona::PERSONA_RENDER,
    PersonaCheck => persona::PERSONA_CHECK,
    PersonaActiveRevision => persona::PERSONA_ACTIVE_REVISION,
    PersonaFlush => persona::PERSONA_FLUSH,
    PersonaRollback => persona::PERSONA_ROLLBACK,
    SidekickModuleRequests => other::SIDEKICK_MODULE_REQUESTS,
    SidekickModuleStop => other::SIDEKICK_MODULE_STOP,
    #[cfg(feature = "test-support")]
    ManagerStatus => manager::MANAGER_STATUS,
    #[cfg(feature = "test-support")]
    ManagerTaskState => manager::MANAGER_TASK_STATE,
    #[cfg(feature = "test-support")]
    ManagerGateEval => manager::MANAGER_GATE_EVAL,
    #[cfg(feature = "test-support")]
    ManagerRunSweep => manager::MANAGER_RUN_SWEEP,
    #[cfg(feature = "test-support")]
    ManagerRunInboxPass => manager::MANAGER_RUN_INBOX_PASS,
    #[cfg(feature = "test-support")]
    ManagerForceState => manager::MANAGER_FORCE_STATE,
    #[cfg(feature = "test-support")]
    ManagerGetIntent => manager::MANAGER_GET_INTENT,
    OperatorFileStatus => other::OPERATOR_FILE_STATUS,
    OperatorFileRead => other::OPERATOR_FILE_READ,
    OperatorFileReadRange => other::OPERATOR_FILE_READ_RANGE,
    OperatorDirList => other::OPERATOR_DIR_LIST,
    FolderBrowse => other::FOLDER_BROWSE,
    PushSenderKeys => other::PUSH_SENDER_KEYS,
    PushSenderKeyAck => other::PUSH_SENDER_KEY_ACK,
    PushConfirmationWaiting => other::PUSH_CONFIRMATION_WAITING,
    PushConfirmationEnded => other::PUSH_CONFIRMATION_ENDED,
    PermissionsList => other::PERMISSIONS_LIST,
    PermissionsRevoke => other::PERMISSIONS_REVOKE,
    DndSet => other::DND_SET,
    DndClear => other::DND_CLEAR,
    InboxPost => other::INBOX_POST,
    InboxWithdraw => other::INBOX_WITHDRAW,
    ChatDeliver => other::CHAT_DELIVER,
    ChatRevoke => other::CHAT_REVOKE,
    VoiceCallDeliver => other::VOICE_CALL_DELIVER,
    RoleDescribe => other::ROLE_DESCRIBE,
    AwaitedWorkOpen => awaited_work::AWAITED_WORK_OPEN,
    AwaitedWorkFinish => awaited_work::AWAITED_WORK_FINISH,
    AwaitedWorkProgress => awaited_work::AWAITED_WORK_PROGRESS,
    AwaitedWorkCancel => awaited_work::AWAITED_WORK_CANCEL,
    AwaitedWorkSync => awaited_work::AWAITED_WORK_SYNC,
    AwaitedWorkList => awaited_work::AWAITED_WORK_LIST,
    WorkerEscapeRequest => worker::WORKER_ESCAPE_REQUEST,
    WorkerEscapeWait => worker::WORKER_ESCAPE_WAIT,
    WorkerEscapeCancel => worker::WORKER_ESCAPE_CANCEL,
    AskWatchPendingForUser => ask::ASK_WATCH_PENDING_FOR_USER,
    FleetStatusWatch => fleet::FLEET_STATUS_WATCH,
    AwaitedWorkApprovalsWatch => awaited_work::AWAITED_WORK_APPROVALS_WATCH,
    AgentSwitchStatusWatch => agent::AGENT_SWITCH_STATUS_WATCH,
    AgentConfigurationWatch => agent::AGENT_CONFIGURATION_WATCH,
    BoardVersionsWatch => board::BOARD_VERSIONS_WATCH,
    RoomsWatchForUser => rooms::ROOMS_WATCH_FOR_USER,
    RoomsPostsWatch => rooms::ROOMS_POSTS_WATCH,
    NoticeWatch => notice::NOTICE_WATCH,
    WorkGraphWatch => work::WORK_GRAPH_WATCH,
    ArtifactListForUserWatch => artifact::ARTIFACT_LIST_FOR_USER_WATCH,
    ReviewListForUserWatch => review::REVIEW_LIST_FOR_USER_WATCH,
    PersonaListWatch => persona::PERSONA_LIST_WATCH,
    PresenceDeliveryWatch => other::PRESENCE_DELIVERY_WATCH,
    AgentConfiguration => agent::AGENT_CONFIGURATION,
    AgentConfigure => agent::AGENT_CONFIGURE,
    ProjectRemovalReview => other::PROJECT_REMOVAL_REVIEW,
    ProjectRemovalStatus => other::PROJECT_REMOVAL_STATUS,
    ProjectRemovalDeletedChats => other::PROJECT_REMOVAL_DELETED_CHATS,
    SessionOpen => session::SESSION_OPEN,
    SessionList => session::SESSION_LIST,
    SessionKeptOnRestore => session::SESSION_KEPT_ON_RESTORE,
    SessionWatch => session::SESSION_WATCH,
    SessionDelete => session::SESSION_DELETE,
    SessionRename => session::SESSION_RENAME,
    SessionPersonas => session::SESSION_PERSONAS,
    ChatHosts => session::CHAT_HOSTS,
    SessionSetPersonas => session::SESSION_SET_PERSONAS,
    SessionSetModel => session::SESSION_SET_MODEL,
    SessionModelChangeCosts => session::SESSION_MODEL_CHANGE_COSTS,
    QuickSessionFolder => other::QUICK_SESSION_FOLDER,
    AgentChatSwitches => agent::AGENT_CHAT_SWITCHES,
    AgentSleep => agent::AGENT_SLEEP,
    AgentPersonWrote => agent::AGENT_PERSON_WROTE,
    CommandsDescribe => commands::DESCRIBE,
    CommandsPreview => commands::PREVIEW,
    CommandsRun => commands::RUN,
    ChatKeptPartDrop => commands::KEPT_PART_DROP,
    SessionDescribe => session::SESSION_DESCRIBE,
    WorkerControl => worker::WORKER_CONTROL,
    WorkerControlState => worker::WORKER_CONTROL_STATE,
    AgentSwitchHarness => agent::AGENT_SWITCH_HARNESS,
    AgentSwitchHarnessCancel => agent::AGENT_SWITCH_HARNESS_CANCEL,
    AgentSwitchStatus => agent::AGENT_SWITCH_STATUS,
    AgentSwitchTargets => agent::AGENT_SWITCH_TARGETS,
    ImportStart => import::IMPORT_START,
    ImportStatus => import::IMPORT_STATUS,
    ImportList => import::IMPORT_LIST,
    ImportWatch => import::IMPORT_WATCH,
    ImportRetry => import::IMPORT_RETRY,
    PersonaFlowsList => persona::PERSONA_FLOWS_LIST,
    PersonaFlowsOverride => persona::PERSONA_FLOWS_OVERRIDE,
    WorkSettle => work::WORK_SETTLE,
    WorkRestamp => work::WORK_RESTAMP,
    WorkRescore => work::WORK_RESCORE,
    FleetBoardItem => fleet::FLEET_BOARD_ITEM,
    FleetWaitsOn => fleet::FLEET_WAITS_ON,
    FleetWorkspaceRead => fleet::FLEET_WORKSPACE_READ,
    #[cfg(feature = "heap-profile")]
    DebugHeapProfile => other::DEBUG_HEAP_PROFILE,
    AthenaCancelView => athena::ATHENA_CANCEL_VIEW,
    AthenaConsult => athena::ATHENA_CONSULT,
    AthenaGetConsult => athena::ATHENA_GET_CONSULT,
    AthenaRenderView => athena::ATHENA_RENDER_VIEW,
    ManagerAdoptOperatorLaunch => manager::MANAGER_ADOPT_OPERATOR_LAUNCH,
    ManagerGetTask => manager::MANAGER_GET_TASK,
    ManagerListTasksForParent => manager::MANAGER_LIST_TASKS_FOR_PARENT,
    ManagerPause => manager::MANAGER_PAUSE,
    ManagerPrompt => manager::MANAGER_PROMPT,
    ManagerRetryQueuedLaunch => manager::MANAGER_RETRY_QUEUED_LAUNCH,
    WorkIntegrate => work::WORK_INTEGRATE,
    WorkListScoped => work::WORK_LIST_SCOPED,
    WorkRenderScopedList => work::WORK_RENDER_SCOPED_LIST,
    WorkRenderShow => work::WORK_RENDER_SHOW,
    WorkRenderValue => work::WORK_RENDER_VALUE,
    WorkResolveAlias => work::WORK_RESOLVE_ALIAS,
    WorkShowComposite => work::WORK_SHOW_COMPOSITE,
    WorkUnblock => work::WORK_UNBLOCK,
    AskGetActiveForTask => tool::ASK_GET_ACTIVE_FOR_TASK,
    AskPromptCampaign => tool::ASK_PROMPT_CAMPAIGN,
    GatherCancel => tool::GATHER_CANCEL,
    GatherWaitStatus => tool::GATHER_WAIT_STATUS,
    WorkCampaignView => tool::WORK_CAMPAIGN_VIEW,
    WorkCancelCampaignItem => tool::WORK_CANCEL_CAMPAIGN_ITEM,
    WorkGet => tool::WORK_GET,
    WorkRearmSlice => tool::WORK_REARM_SLICE,
    WorkRenderPrompt => tool::WORK_RENDER_PROMPT,
    WorkRenderWait => tool::WORK_RENDER_WAIT,
    WorkSetStatus => tool::WORK_SET_STATUS,
    WorkStampMerged => tool::WORK_STAMP_MERGED,
    PeerListPeers => tool::PEER_LIST_PEERS,
    PeerListInbox => tool::PEER_LIST_INBOX,
    PeerCountInbox => tool::PEER_COUNT_INBOX,
    PeerGetInboxMessage => tool::PEER_GET_INBOX_MESSAGE,
    PeerMarkRead => tool::PEER_MARK_READ,
    PeerDiscardMessage => tool::PEER_DISCARD_MESSAGE,
    PeerRender => tool::PEER_RENDER,
    AskAppendContext => tool::ASK_APPEND_CONTEXT,
    AskUpdateUserAsk => tool::ASK_UPDATE_USER_ASK,
    AskSupervisorAnswer => tool::ASK_SUPERVISOR_ANSWER,
    AskSupervisorEscalate => tool::ASK_SUPERVISOR_ESCALATE,
    AskRender => tool::ASK_RENDER,
    RoomsRsvp => rooms::ROOMS_RSVP,
    RoomsEnter => rooms::ROOMS_ENTER,
    RoomsPollOpen => rooms::ROOMS_POLL_OPEN,
    RoomsPollVote => rooms::ROOMS_POLL_VOTE,
    RoomsPollClose => rooms::ROOMS_POLL_CLOSE,
    RoomsGrantStage => rooms::ROOMS_GRANT_STAGE,
    RoomsReleaseStage => rooms::ROOMS_RELEASE_STAGE,
    RoomsAgendaAdvance => rooms::ROOMS_AGENDA_ADVANCE,
    RoomsTool => rooms::ROOMS_TOOL,
    RoomsWaitStep => rooms::ROOMS_WAIT_STEP,
}

mod tool;

impl Op {
    pub(crate) fn from_name(name: &str) -> Option<Self> {
        Self::by_name().get(name).copied()
    }

    pub(crate) fn by_name() -> &'static HashMap<&'static str, Self> {
        static BY_NAME: OnceLock<HashMap<&'static str, Op>> = OnceLock::new();
        BY_NAME.get_or_init(|| {
            let mut rows = HashMap::with_capacity(Self::ALL.len());
            for &op in Self::ALL {
                let name = op.row().name;
                assert!(
                    rows.insert(name, op).is_none(),
                    "duplicate operation: {name}"
                );
            }
            rows
        })
    }
}

fn rows() -> impl Iterator<Item = &'static Row> {
    Op::ALL.iter().copied().map(Op::row)
}

pub(crate) fn lookup(name: &str) -> Option<&'static Row> {
    Op::from_name(name).map(Op::row)
}

#[cfg(test)]
mod tests;

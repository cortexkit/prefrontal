use super::*;

pub(super) static ATTACHMENT_BEGIN: Row = Row {
    shown: Some(Shown::new("Start a photo upload", Group::Questions, 9)),
    requires: &[
        Op::AttachmentAppend,
        Op::AttachmentStatus,
        Op::AttachmentCommit,
    ],
    paired: Paired::AppAndPhone(32),
    terminal: Terminal::NoPlainWrite,
    ..mutate("attachment.begin")
};

pub(super) static ATTACHMENT_APPEND: Row = Row {
    shown: Some(Shown::new("Upload part of a photo", Group::Questions, 10)),
    requires: &[
        Op::AttachmentBegin,
        Op::AttachmentStatus,
        Op::AttachmentCommit,
    ],
    paired: Paired::AppAndPhone(31),
    max_request_bytes: Some(
        prefrontal_base::attachments::commands::ATTACHMENT_MAX_CHUNK_BYTES as u64,
    ),
    terminal: Terminal::NoPlainWrite,
    ..mutate(prefrontal_base::attachments::commands::APPEND)
};

pub(super) static ATTACHMENT_STATUS: Row = Row {
    shown: Some(Shown::new("Check a photo upload", Group::Questions, 11)),
    requires: &[
        Op::AttachmentBegin,
        Op::AttachmentAppend,
        Op::AttachmentCommit,
    ],
    paired: Paired::AppAndPhone(34),
    terminal: Terminal::Served,
    plain: Some(plain::ID_LOOKUP),
    ..query("attachment.status")
};

pub(super) static ATTACHMENT_COMMIT: Row = Row {
    shown: Some(Shown::new("Finish a photo upload", Group::Questions, 12)),
    requires: &[
        Op::AttachmentBegin,
        Op::AttachmentAppend,
        Op::AttachmentStatus,
    ],
    paired: Paired::AppAndPhone(33),
    terminal: Terminal::NoPlainWrite,
    ..mutate("attachment.commit")
};

pub(super) static HARNESS_CAPABILITIES: Row = Row {
    terminal: Terminal::Served,
    plain: Some(plain::CAPABILITIES),
    ..query(prefrontal_base::harness_controls::OP_CAPABILITIES)
};

pub(super) static PEER_ENQUEUE_MESSAGE: Row = Row {
    terminal: Terminal::Served,
    ..mutate("peer.enqueue_message")
};

pub(super) static WAKE_CREATE: Row = Row {
    terminal: Terminal::NoPlainWrite,
    ..mutate(prefrontal_base::wake_ops::OP_CREATE)
};

pub(super) static POLICY_RESOLVE: Row = Row {
    terminal: Terminal::Served,
    plain: Some(plain::APPROVAL_RULES),
    ..query(prefrontal_base::policy_ops::OP_RESOLVE)
};

pub(super) static POLICY_SET: Row = Row {
    terminal: Terminal::NoPlainWrite,
    ..mutate(prefrontal_base::policy_ops::OP_SET)
};

pub(super) static POLICY_LIST: Row = Row {
    terminal: Terminal::Served,
    plain: Some(plain::APPROVAL_RULES),
    ..query(prefrontal_base::policy_ops::OP_LIST)
};

pub(super) static STORE_VACUUM: Row = Row {
    terminal: Terminal::Served,
    ..mutate("store.vacuum")
};

pub(super) static WINDOW_CHECK: Row = Row {
    terminal: Terminal::Served,
    plain: Some(plain::MODULE_HEALTH),
    ..mutate(prefrontal_base::window_check::OP)
};

pub(super) static CODEMODE_RUN_SCOPE_OPEN: Row = Row {
    terminal: Terminal::Served,
    ..mutate(prefrontal_base::codemode_scope::OPEN)
};

pub(super) static CODEMODE_RUN_SCOPE_CLOSE: Row = Row {
    terminal: Terminal::Served,
    ..mutate(prefrontal_base::codemode_scope::CLOSE)
};

pub(super) static DIAGNOSTICS_WRITES_CENSUS: Row = Row {
    terminal: Terminal::Served,
    plain: Some(plain::MODULE_HEALTH),
    ..query("diagnostics.writes_census")
};

pub(super) static DIAGNOSTICS_FINDINGS: Row = Row {
    flow: Flow::Direct(0),
    terminal: Terminal::Served,
    plain: Some(plain::MODULE_HEALTH),
    ..query(prefrontal_base::diagnostics_findings::OP)
};

pub(super) static DIAGNOSTICS_MEMORY: Row = Row {
    description: Some("Show what Prefrontal's memory consists of"),
    terminal: Terminal::Served,
    plain: Some(plain::MODULE_HEALTH),
    ..query(prefrontal_core_module::manager_runtime::memory_report::OP)
};

pub(super) static ATTRIBUTION_READ: Row = query("attribution.read");

pub(super) static SCOPE_DESCRIBE_AGENT: Row = Row {
    description: Some("Operator read: the scope core published to the daemon for a head (workdir, project_id, epoch), as the daemon reports it now."),
    ..query(prefrontal_base::scope_owner::describe_agent::OP)
};

pub(super) static PEER_THREAD: Row = Row {
    description: Some("Operator apps only: the peer messages two agents sent each other, newest first, in pages of up to 200. Pass around with a peer message id to center the page on that message. Continue with before (the next token) for older messages or after (the newer token) for newer messages. Each message includes urgency (high, medium, or low). Messages stored without both agent ids are left out, never guessed from sessions or names, as are messages the recipient discarded."),
    shown: Some(Shown::new("Read messages between agents", Group::Rooms, 16)),
    paired: Paired::AppAndPhone(58),
    terminal: Terminal::ManagerAppOnly,
    ..query(prefrontal_base::peer_thread::OP)
};

pub(super) static PRESENCE_DELIVERY_GET: Row = Row {
    shown: Some(Shown::new(
        "Show where alerts are delivered",
        Group::Notices,
        8,
    )),
    ..query(prefrontal_base::presence_delivery::OP)
};

pub(super) static PAGE_BUNDLE: Row = Row {
    shown: Some(Shown::new("Open a page an agent made", Group::Files, 6)),
    paired: Paired::AppAndPhone(57),
    terminal: Terminal::ManagerAppOnly,
    ..mutate(prefrontal_base::page_bundle::OP)
};

pub(super) static EVENTS_GET: Row = Row {
    terminal: Terminal::Served,
    ..query(prefrontal_base::digest_events::OP)
};

pub(super) static DELIVERY_RECEIPT: Row = Row {
    // This operation uses the handler’s own caller admission.
    through: Through::PlainWrites,
    terminal: Terminal::Served,
    ..mutate(prefrontal_base::harness_delivery_ops::RECEIPT)
};

pub(super) static HEAD_READER_GRANT: Row = Row {
    shown: Some(Shown::new(
        "Let a voice call follow an agent",
        Group::Agents,
        41,
    )),
    requires: &[Op::HeadReaderEnd],
    paired: Paired::AppAndPhone(46),
    ..mutate(prefrontal_core_module::head_reader::GRANT)
};

pub(super) static HEAD_READER_END: Row = Row {
    shown: Some(Shown::new(
        "Stop a voice call following an agent",
        Group::Agents,
        42,
    )),
    paired: Paired::AppAndPhone(45),
    ..mutate(prefrontal_core_module::head_reader::END)
};

pub(super) static HEAD_READER_LIST: Row = Row {
    shown: Some(Shown::new(
        "List voice calls following agents",
        Group::Agents,
        43,
    )),
    paired: Paired::AppAndPhone(47),
    ..query(prefrontal_core_module::head_reader::LIST)
};

pub(super) static HEAD_READER_BOARD: Row = Row {
    terminal: Terminal::Served,
    ..query(prefrontal_core_module::head_reader::BOARD)
};

pub(super) static PROJECT_RESOLVE: Row = Row {
    terminal: Terminal::Served,
    plain: Some(plain::AGENT_PROJECT_FACTS),
    ..query(prefrontal_base::project_resolve::OP_RESOLVE)
};

pub(super) static PROJECT_FOLDER_CHECK: Row = Row {
    through: Through::Breaker,
    terminal: Terminal::Served,
    ..query(crate::project_folder::CHECK)
};

pub(super) static PROJECT_FOLDER_HOLD: Row = Row {
    through: Through::Breaker,
    terminal: Terminal::Served,
    ..mutate(crate::project_folder::HOLD)
};

pub(super) static RESTORE_HERE: Row = Row {
    terminal: Terminal::Served,
    plain: Some(plain::AGENT_PROJECT_FACTS),
    ..query(crate::restored_start::HERE)
};

pub(super) static RESTORE_HERE_SINCE: Row = Row {
    terminal: Terminal::Served,
    plain: Some(plain::AGENT_PROJECT_FACTS),
    ..query(crate::restored_start::HERE_SINCE)
};

pub(super) static OBSERVE_RECENT_RUNS: Row = Row {
    terminal: Terminal::Served,
    plain: Some(plain::MODULE_HEALTH),
    ..query("observe.recent_runs")
};

pub(super) static SIDEKICK_MODULE_REQUESTS: Row = Row {
    // This operation uses the handler’s own caller admission.
    through: Through::PlainWrites,
    terminal: Terminal::Served,
    ..query(prefrontal_core_module::sidekick_module_stop::LIST)
};

pub(super) static SIDEKICK_MODULE_STOP: Row = Row {
    // This operation uses the handler’s own caller admission.
    through: Through::PlainWrites,
    terminal: Terminal::Served,
    ..mutate(prefrontal_core_module::sidekick_module_stop::STOP)
};

pub(super) static OPERATOR_FILE_STATUS: Row = Row {
    shown: Some(Shown::new("Check a file on this computer", Group::Files, 9)),
    paired: Paired::AppAndPhone(56),
    ..query(prefrontal_base::operator_file::OP_STATUS)
};

pub(super) static OPERATOR_FILE_READ: Row = Row {
    shown: Some(Shown::new("Read a file on this computer", Group::Files, 7)),
    paired: Paired::AppAndPhone(54),
    ..query(prefrontal_base::operator_file::OP_READ)
};

pub(super) static OPERATOR_FILE_READ_RANGE: Row = Row {
    shown: Some(Shown::new(
        "Read part of a file on this computer",
        Group::Files,
        8,
    )),
    paired: Paired::AppAndPhone(55),
    ..query(prefrontal_base::operator_file::OP_READ_RANGE)
};

pub(super) static OPERATOR_DIR_LIST: Row = Row {
    shown: Some(Shown::new(
        "List a folder on this computer",
        Group::Files,
        10,
    )),
    ..query(prefrontal_base::operator_file::OP_DIR_LIST)
};

pub(super) static FOLDER_BROWSE: Row = Row {
    shown: Some(Shown::new("Browse folders", Group::FolderBrowse, 0)),
    paired: Paired::App(44),
    terminal: Terminal::Served,
    ..query(prefrontal_base::folder_browse::OP)
};

pub(super) static PUSH_SENDER_KEYS: Row = Row {
    shown: Some(Shown::new(
        "Get the keys that open notifications",
        Group::Notices,
        6,
    )),
    paired: Paired::Phone(70),
    terminal: Terminal::Served,
    ..query(prefrontal_base::push_auth::OP_SENDER_KEYS)
};

pub(super) static PUSH_SENDER_KEY_ACK: Row = Row {
    shown: Some(Shown::new("Confirm notification keys", Group::Notices, 7)),
    requires: &[Op::PushSenderKeys],
    paired: Paired::Phone(69),
    terminal: Terminal::Served,
    ..mutate(prefrontal_base::push_auth::OP_SENDER_KEY_ACK)
};

pub(super) static PUSH_CONFIRMATION_WAITING: Row = Row {
    terminal: Terminal::Served,
    ..mutate(prefrontal_core_module::confirmation_push::WAITING)
};

pub(super) static PUSH_CONFIRMATION_ENDED: Row = Row {
    terminal: Terminal::Served,
    ..mutate(prefrontal_core_module::confirmation_push::ENDED)
};

pub(super) static PERMISSIONS_LIST: Row = Row {
    // This operation uses the handler’s own caller admission.
    through: Through::PlainWrites,
    terminal: Terminal::Served,
    ..query(prefrontal_core_module::module_permissions::LIST)
};

pub(super) static PERMISSIONS_REVOKE: Row = Row {
    // This operation uses the handler’s own caller admission.
    through: Through::PlainWrites,
    terminal: Terminal::Served,
    ..mutate(prefrontal_core_module::module_permissions::REVOKE)
};

pub(super) static DND_SET: Row = Row {
    shown: Some(Shown::new("Set Do not disturb or Sleep", Group::Agents, 27)),
    requires: &[Op::DndClear],
    paired: Paired::AppAndPhone(41),
    confirm: Confirm::Routine(1),
    terminal: Terminal::UserDnd,
    ..mutate(prefrontal_base::inbox::phone::OP_SET)
};

pub(super) static DND_CLEAR: Row = Row {
    shown: Some(Shown::new(
        "End Do not disturb or wake an agent",
        Group::Agents,
        28,
    )),
    paired: Paired::AppAndPhone(40),
    confirm: Confirm::Routine(2),
    terminal: Terminal::UserDnd,
    ..mutate(prefrontal_base::inbox::phone::OP_CLEAR)
};

pub(super) static INBOX_POST: Row = Row {
    // This operation uses the handler’s own caller admission.
    through: Through::PlainWrites,
    terminal: Terminal::Served,
    ..mutate(cortexkit_role_agent_inbox::ops::INBOX_POST)
};

pub(super) static INBOX_WITHDRAW: Row = Row {
    // This operation uses the handler’s own caller admission.
    through: Through::PlainWrites,
    terminal: Terminal::Served,
    ..mutate(cortexkit_role_agent_inbox::ops::INBOX_WITHDRAW)
};

pub(super) static CHAT_DELIVER: Row = Row {
    // Module delivery checks the sender rather than the project’s settings.
    through: Through::Breaker,
    terminal: Terminal::Served,
    ..mutate(prefrontal_base::inbox::chat::OP)
};

pub(super) static CHAT_REVOKE: Row = Row {
    // Module delivery checks the sender rather than the project’s settings.
    through: Through::Breaker,
    terminal: Terminal::Served,
    ..mutate(prefrontal_base::inbox::chat::REVOKE_OP)
};

pub(super) static VOICE_CALL_DELIVER: Row = Row {
    // Module delivery checks the sender rather than the project’s settings.
    through: Through::Breaker,
    shown: Some(Shown::new(
        "Hand over the words of a voice call",
        Group::Agents,
        44,
    )),
    terminal: Terminal::Served,
    ..mutate(prefrontal_base::inbox::voice_call::OP)
};

pub(super) static ROLE_DESCRIBE: Row = Row {
    terminal: Terminal::Served,
    plain: Some(plain::CAPABILITIES),
    ..query(cortexkit_role_tool_provider::ops::ROLE_DESCRIBE)
};

pub(super) static PRESENCE_DELIVERY_WATCH: Row = Row {
    // A watch applies the gates for the read it replaces.
    through: Through::Nothing,
    shown: Some(Shown::new(
        "Watch where alerts are delivered",
        Group::Notices,
        9,
    )),
    delivery: Some(&WATCH),
    stream: true,
    terminal: Terminal::Served,
    ..query("presence.delivery_watch")
};

pub(super) static PROJECT_REMOVAL_REVIEW: Row = Row {
    // This handler checks the app or module route itself.
    through: Through::Nothing,
    shown: Some(Shown::new(
        "Review a project's chats before removal",
        Group::ProjectRemoval,
        0,
    )),
    paired: Paired::AppAndPhone(67),
    terminal: Terminal::Served,
    ..query("project.removal_review")
};

pub(super) static PROJECT_REMOVAL_STATUS: Row = Row {
    // This handler checks the app or module route itself.
    through: Through::Nothing,
    shown: Some(Shown::new(
        "Show chat removal progress",
        Group::ProjectRemoval,
        1,
    )),
    paired: Paired::AppAndPhone(68),
    terminal: Terminal::Served,
    ..query("project.removal_status")
};

pub(super) static PROJECT_REMOVAL_DELETED_CHATS: Row = Row {
    // This handler checks the app or module route itself.
    through: Through::Nothing,
    shown: Some(Shown::new(
        "Read deleted project chats",
        Group::ProjectRemoval,
        2,
    )),
    terminal: Terminal::Served,
    ..query("project.removal_deleted_chats")
};

pub(super) static QUICK_SESSION_FOLDER: Row = Row {
    // This handler checks the app or module route itself.
    through: Through::Nothing,
    shown: Some(Shown::new(
        "Read a quick session's folder",
        Group::QuickSessions,
        7,
    )),
    terminal: Terminal::Served,
    ..query("quick_session.folder")
};

#[cfg(feature = "heap-profile")]
pub(super) static DEBUG_HEAP_PROFILE: Row = Row {
    description: Some("Write a private heap profile of core beside its store and return its path."),
    ..mutate(prefrontal_core_module::heap_profile::OP)
};

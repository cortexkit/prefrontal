//! Owner RPCs for a harness move. A received refusal or malformed reply is
//! distinct from a transport failure, which may hide an applied effect.

use std::collections::BTreeMap;

use async_trait::async_trait;
use prefrontal_core_store::runner_head::{
    switch_harness::app::{AppSwitchStall, FreezeBlocker, FreezeReceipt},
    RunnerHeadBinding,
};
use prefrontal_core_store::user_notice::UserNoticeContent;
use serde::{Deserialize, Serialize};
use serde_json::Value;

mod sealed;
pub use sealed::*;

pub const AFT_MODULE: &str = "aft";
pub const COPY_SESSION_OP: &str = "agent_data.copy_session";

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CallFailure {
    Transport {
        code: &'static str,
        owner_code: Option<String>,
        message: String,
        before_dispatch: bool,
    },
    OwnerRefused {
        code: String,
        message: String,
    },
    /// The owner did nothing, for a reason that passes by itself: the same
    /// request may be accepted later. `resets_at_ms` is the time a used-up
    /// account named for that.
    RefusedForNow {
        code: String,
        message: String,
        resets_at_ms: Option<i64>,
    },
    UnreadableReply,
}

impl CallFailure {
    pub fn transport(
        code: &'static str,
        message: impl Into<String>,
        before_dispatch: bool,
    ) -> Self {
        Self::Transport {
            code,
            owner_code: None,
            message: message.into(),
            before_dispatch,
        }
    }

    pub fn route_refused(code: String, message: String) -> Self {
        Self::Transport {
            code: "route_open_refused",
            owner_code: Some(code),
            message,
            before_dispatch: true,
        }
    }
}

pub type CallResult<T> = Result<T, CallFailure>;

#[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum Answer<T, R> {
    Accepted(T),
    Refused(R),
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct Chat {
    pub harness: String,
    pub session: String,
    pub runner: String,
}

impl From<&RunnerHeadBinding> for Chat {
    fn from(binding: &RunnerHeadBinding) -> Self {
        Self {
            harness: binding.harness.clone(),
            session: binding.native_session.clone(),
            runner: binding.runner_module.clone(),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct CodeHistoryRequest {
    pub request_key: String,
    pub from: CodeHistorySession,
    pub to: CodeHistorySession,
    pub folder: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct CodeHistorySession {
    pub harness: String,
    pub session: String,
}

impl From<&RunnerHeadBinding> for CodeHistorySession {
    fn from(binding: &RunnerHeadBinding) -> Self {
        Self {
            harness: if binding.runner_module == "broca" {
                "broca".into()
            } else {
                binding.harness.clone()
            },
            session: binding.native_session.clone(),
        }
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CodeHistoryCopy {
    Done {
        undo_files: u64,
        undo_entries: u64,
        checkpoints: u64,
        dropped: BTreeMap<String, u64>,
        already_done: bool,
    },
    Busy,
}

#[async_trait]
pub trait Aft: Send + Sync {
    async fn copy_session(&self, request: &CodeHistoryRequest) -> CallResult<CodeHistoryCopy>;
}

#[derive(Debug, Eq, PartialEq)]
pub enum Freeze {
    Busy(Option<FreezeBlocker>),
    Frozen,
}

impl Freeze {
    pub(super) fn receipt(&self) -> FreezeReceipt {
        match self {
            Self::Busy(_) => FreezeReceipt::Busy,
            Self::Frozen => FreezeReceipt::Frozen,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct TranslateRequest {
    pub to: String,
    pub model: Value,
    pub through_mid: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_name: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct MoveList {
    pub id: String,
    pub messages: u64,
    pub bytes: u64,
    pub sha256: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ExportFile {
    pub source: ExportSource,
    pub source_map: ExportSourceMap,
    pub tag_floor: u64,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ExportSource {
    pub harness: String,
    pub session: String,
    pub path: String,
    pub sha256: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ExportSourceMap {
    pub path: String,
    pub sha256: String,
}

#[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum Translation {
    Thalamus {
        session_id_new: String,
        session_ref_new: String,
        list: MoveList,
    },
    Broca(ExportFile),
}

#[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum TranslateRefusal {
    SessionMoving,
    NewerMessage,
    SessionBusy,
    NewestHasTools,
    NewestNotStandalone,
    DestinationNotFresh,
    NotSupported,
    NotFrozen,
    InvalidParams,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ImportRequest {
    pub import_id: String,
    pub destination: Chat,
    pub file: ExportFile,
    pub model: Value,
    pub reader: &'static str,
}

#[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum ImportRefusal {
    SendIdReuse,
    SourceMapInvalid,
}

#[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum Release {
    Pending,
    Deleted,
    Absent,
}

/// A documented refusal that keeps the owner's diagnostics.
#[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Refused {
    pub code: String,
    pub message: String,
}

#[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum WrapUpStart {
    Scheduled { total_messages: u64 },
    NothingToDo { through_message_id: Option<String> },
}

#[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(untagged)]
pub enum WrapUpRefusal {
    Owner {
        kind: WrapUpRefusalKind,
        message: String,
        detail: Option<Value>,
    },
    // Older switches saved only the refusal kind, without the owner error body.
    Recorded(WrapUpRefusalKind),
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum WrapUpRefusalKind {
    SessionUnknown,
    SessionMoving,
    SessionMoved,
    ChatHeld,
    NotReady,
    TranscriptBehind,
    SummarizerOff,
    RequestConflict,
    NoSafeBoundary,
}

impl WrapUpRefusal {
    pub fn kind(&self) -> WrapUpRefusalKind {
        match self {
            Self::Owner { kind, .. } | Self::Recorded(kind) => *kind,
        }
    }
}

impl WrapUpRefusalKind {
    pub fn reason(self) -> &'static str {
        match self {
            Self::SessionUnknown => "session_unknown",
            Self::SessionMoving => "session_moving",
            Self::SessionMoved => "session_moved",
            Self::ChatHeld => "chat_held",
            Self::NotReady => "not_ready",
            Self::TranscriptBehind => "transcript_behind",
            Self::SummarizerOff => "summarizer_off",
            Self::RequestConflict => "request_conflict",
            Self::NoSafeBoundary => "no_safe_boundary",
        }
    }

    pub fn retryable(self) -> bool {
        matches!(self, Self::NotReady | Self::ChatHeld)
    }
}

pub struct SummarizerRead {
    /// Keep the owner object intact for the app's progress display.
    pub progress: Value,
    pub status: WrapUpStatus,
}

pub enum WrapUpStatus {
    Running,
    Waiting { until_ms: Option<i64> },
    SpendLimit { until_ms: Option<i64> },
    Finished { through_message_id: Option<String> },
    Stopped,
}

/// Hints for the requested chat. A read, not the hint, is authoritative.
#[async_trait]
pub trait SummarizerWatch: Send {
    /// `false` means the watch ended. Dropping this wait closes no owner work.
    async fn next(&mut self) -> CallResult<bool>;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ListOwner {
    Source,
    Destination,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct MoveListRef {
    pub served_by: ListOwner,
    #[serde(flatten)]
    pub list: MoveList,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct MoveRequest {
    pub switch_id: String,
    pub source: Chat,
    pub destination: Chat,
    pub list: MoveListRef,
}

#[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum MoveCheck {
    Running {
        retry_after_ms: u64,
    },
    Ok,
    OkWithPromptTokens {
        prompt_tokens: u64,
    },
    /// Magic Context could not take a list-reader slot. Nothing was checked.
    Busy,
    #[serde(rename = "RefusedWithObstacles")]
    Refused(MoveCheckRefusal),
    /// Old switches may resume with a saved refusal that has no obstacles.
    #[serde(rename = "Refused")]
    LegacyRefused,
    OwnerRefused(Refused),
}

#[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct MoveCheckRefusal {
    pub obstacles: Vec<Value>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub truncated: bool,
}

#[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum MoveRun {
    Running {
        retry_after_ms: u64,
    },
    Done {
        view: Value,
        tag_checkpoint: Value,
        source_advanced: bool,
    },
    Incomplete {
        rerun: bool,
    },
    NotChecked,
    /// Magic Context could not take a list-reader slot. Nothing was written.
    Busy,
    /// A chat did not drain before Magic Context's local wait expired.
    ChatHeld,
    Refused(Refused),
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct InstallViewRequest {
    pub view: Value,
    pub tag_checkpoint: Value,
}

/// RPC futures must reach a reply or a transport timeout. The driver keeps
/// polling a forward RPC after cancellation so cleanup cannot overtake it.
#[async_trait]
pub trait Thalamus: SealedRunner {
    async fn freeze(&self, switch_id: &str, source: &RunnerHeadBinding) -> CallResult<Freeze>;

    async fn translate(
        &self,
        switch_id: &str,
        source: &RunnerHeadBinding,
        request: &TranslateRequest,
    ) -> CallResult<Answer<Translation, TranslateRefusal>>;

    async fn abort(
        &self,
        switch_id: &str,
        source: &RunnerHeadBinding,
    ) -> CallResult<Answer<(), Refused>>;

    async fn install_view(
        &self,
        switch_id: &str,
        source: &RunnerHeadBinding,
        session_id_new: &str,
        request: &InstallViewRequest,
    ) -> CallResult<Answer<(), Refused>>;

    async fn release_source(
        &self,
        switch_id: &str,
        source: &RunnerHeadBinding,
    ) -> CallResult<Answer<Release, Refused>>;
}

#[async_trait]
pub trait MagicContext: Send + Sync {
    /// Whether Magic Context can follow a chat whose closed messages stay in
    /// sealed parts.
    async fn follows_sealed_history(&self) -> CallResult<bool>;

    async fn wrapup_start(
        &self,
        switch_id: &str,
        chat: &Chat,
    ) -> CallResult<Answer<WrapUpStart, WrapUpRefusal>>;

    async fn summarizer_watch(
        &self,
        switch_id: &str,
        chat: &Chat,
    ) -> CallResult<Box<dyn SummarizerWatch>>;

    async fn summarizer_read(&self, switch_id: &str, chat: &Chat) -> CallResult<SummarizerRead>;

    async fn move_check(&self, request: &MoveRequest) -> CallResult<MoveCheck>;

    async fn move_run(&self, request: &MoveRequest) -> CallResult<MoveRun>;
}

#[async_trait]
pub trait ModelRunner: SealedRunner {
    async fn import(&self, request: &ImportRequest) -> CallResult<Answer<MoveList, ImportRefusal>>;

    async fn release(
        &self,
        switch_id: &str,
        destination: &Chat,
    ) -> CallResult<Answer<Release, Refused>>;

    async fn install_view(
        &self,
        switch_id: &str,
        destination: &Chat,
        request: &InstallViewRequest,
    ) -> CallResult<Answer<(), Refused>>;
}

pub struct ComposedPlan {
    pub plan: Value,
    pub identity: String,
    pub route_projection: Option<prefrontal_core_store::runner_head_typed::RouteProjection>,
}

/// How far the runtime's own commit path came.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Commit {
    Committed,
    /// Nothing started: the plan names a compaction provider, but the chat was
    /// imported without a move list.
    MemoryLeftBehind,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct FirstSend {
    pub send_id: String,
    pub prompt: &'static str,
}

/// Runtime-owned compose and cutover operations. A refusal that passes by
/// itself is `RefusedForNow`, and the driver sends the same request again. Any
/// other refusal stops the switch.
#[async_trait]
pub trait Start: Send + Sync {
    /// The input tokens `model` accepts, or `None` when that isn't known.
    async fn input_limit(&self, harness: &str, model: &Value) -> Option<u64>;

    /// Whether the plan the staged session would be started with now names a
    /// compaction provider. Composes that plan and keeps nothing of it. While a
    /// module that decides this is away, the answer is a transport failure and
    /// never "no".
    async fn plans_compaction(&self, staged: &RunnerHeadBinding) -> CallResult<bool>;

    /// Run the shared commit path against the app's staged destination. Return
    /// success only after finish; a retry must not roll back the scope. For a
    /// switch with sealed history, stop before finish: the driver still has to
    /// close the old session, and finishes the switch itself.
    async fn commit_thalamus(&self, switch_id: &str) -> CallResult<Commit>;

    async fn compose_broca(
        &self,
        switch_id: &str,
        staged: &RunnerHeadBinding,
    ) -> CallResult<ComposedPlan>;

    /// Send using the binding's pinned plan and sealed model. Only an accepted
    /// response object proves the first turn was handed to the destination.
    async fn first_send(
        &self,
        pinned: &RunnerHeadBinding,
        request: &FirstSend,
    ) -> CallResult<Answer<Value, Refused>>;

    async fn register(&self, switch_id: &str, destination: &RunnerHeadBinding) -> CallResult<()>;

    async fn end_binding(&self, switch_id: &str, source: &RunnerHeadBinding) -> CallResult<()>;
}

/// Insert through the existing notice producers. A duplicate key is success.
#[async_trait]
pub trait Notices: Send + Sync {
    async fn person_stuck(
        &self,
        switch_id: &str,
        episode: i64,
        content: UserNoticeContent,
    ) -> CallResult<()>;

    /// The switch goes on by itself, but its last step waits for the new harness.
    async fn person_waiting(&self, switch_id: &str, content: UserNoticeContent) -> CallResult<()>;

    async fn alfonso_done(&self, agent_id: &str, key: &str, text: &str) -> CallResult<()>;

    async fn person_stalled(
        &self,
        switch_id: &str,
        stall: AppSwitchStall,
        content: UserNoticeContent,
    ) -> CallResult<()>;

    async fn alfonso_stalled(
        &self,
        agent_id: &str,
        stall: AppSwitchStall,
        key: &str,
        text: &str,
    ) -> CallResult<()>;
}

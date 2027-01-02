//! The calls of a switch that leaves a chat's closed messages in sealed parts.
//!
//! Every call that changes something carries a request key. The driver repeats a
//! call with the same key and the same content after a lost reply or a restart,
//! and the runner answers a repeat with its first terminal answer.
//!
//! A refusal that ends the call is `Answer::Refused`. A refusal that asks for the
//! same request again later is a `CallFailure::Transport` with the owner's code,
//! so that the driver repeats it like any call whose reply it didn't get.

use async_trait::async_trait;
use prefrontal_core_store::runner_head::RunnerHeadBinding;
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub use cortexkit_role_llm_runner::sealed::Formats;
pub use prefrontal_core_store::runner_head::switch_harness::app::{
    NewestMessage, PartEnd, SealedHistory, SealedPart,
};

use super::{Answer, CallResult, Chat, FreezeBlocker, InstallViewRequest, MoveList, Refused};

/// The refusal of a source whose chat needs its parts to move, but can't seal
/// what is still missing.
pub const SEALED_HISTORY_UNAVAILABLE: &str = "sealed_history_unavailable";

/// The `reason` of that refusal, with `free_bytes` and `needed_bytes`.
pub const NOT_ENOUGH_SPACE: &str = "not_enough_space";

/// What a runner declares about sealed parts.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SealedStores {
    /// The store this runner writes its own parts to.
    pub store: String,
    /// Every store whose parts it can open.
    pub reads: Vec<String>,
    /// Every record format it can read, by store. `None` when it doesn't say.
    pub formats: Option<Formats>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct SealedTarget {
    pub harness: String,
    pub model: Value,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct SealedFreezeRequest {
    pub move_id: String,
    pub request_key: String,
    pub to: SealedTarget,
    /// The input tokens the new model accepts. Without it the source can't tell
    /// whether the messages in use fit, and answers `fits: false`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_limit: Option<u64>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SealedFreeze {
    /// Not frozen yet. The chat keeps taking messages while the source seals.
    Sealing { done: u64, total: u64 },
    /// Frozen, but input it accepted earlier is still running.
    Busy(Option<FreezeBlocker>),
    /// Frozen, but the running turn waits for the person, for the reason the
    /// runner names. Nothing resumes that turn while the chat is frozen.
    Paused(String),
    /// Frozen and idle.
    Frozen {
        /// `None` when the source can't seal this chat.
        history: Option<SealedHistory>,
        /// Every record format that a reader of the frozen chat needs, by
        /// store. `None` when the source doesn't say.
        formats: Option<Formats>,
    },
    /// Refused, because the disk has too little space for the sealed messages.
    NoSpace {
        free_bytes: Option<u64>,
        needed_bytes: u64,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct SealedExportRequest {
    pub move_id: String,
    pub request_key: String,
    pub through_mid: String,
    /// The module that runs the destination, which reads the package.
    pub reader: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct MovePackage {
    pub runner_module: String,
    pub package_id: String,
    pub bytes: u64,
    pub sha256: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct SealedImportRequest {
    pub move_id: String,
    pub request_key: String,
    /// The module that runs the destination.
    pub runner: String,
    pub to: SealedTarget,
    /// The name we chose for the new session. Every route to it is bound to
    /// this name, also when the harness gives the session an id of its own.
    pub session_name: String,
    pub package: MovePackage,
    pub parts: Vec<SealedPart>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct SealedImport {
    /// The harness's own id of the new session, which can differ from the name.
    pub session_id_new: String,
    pub session_ref_new: String,
    /// The move list, which the destination serves and Magic Context reads.
    /// `None` when the old session had no compaction provider: there is no
    /// memory to move then. It never means that something went wrong.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub list: Option<MoveList>,
}

/// Names a move to a runner that only has to end or undo something for it.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct SealedMoveCall {
    pub move_id: String,
    pub request_key: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ChatSealing {
    /// Every record format that a reader of this chat would need if it moved
    /// now, by store. `None` when its runner can't tell.
    pub formats: Option<Formats>,
    /// The runner's word for why it can't seal the older messages. It is there only for a
    /// cause that doesn't pass with time alone; `None` promises nothing.
    pub blocked: Option<String>,
}

/// One runner module's side of a sealed switch, as source or as destination.
/// The chat or binding passed in names the module that must serve the call.
#[async_trait]
pub trait SealedRunner: Send + Sync {
    async fn end_account_wait(
        &self,
        switch_id: &str,
        source: &RunnerHeadBinding,
    ) -> CallResult<bool>;

    /// What the module `runner` declares for its harness `harness`, or `None`
    /// when it doesn't seal. One module can run several harnesses and declares
    /// for each what that one can do.
    async fn sealed_stores(&self, runner: &str, harness: &str) -> CallResult<Option<SealedStores>>;

    /// What this chat's runner says about moving its older messages now.
    async fn chat_sealing(&self, source: &RunnerHeadBinding) -> CallResult<ChatSealing>;

    async fn freeze_sealed(
        &self,
        source: &RunnerHeadBinding,
        request: &SealedFreezeRequest,
    ) -> CallResult<Answer<SealedFreeze, Refused>>;

    async fn export_sealed(
        &self,
        source: &RunnerHeadBinding,
        request: &SealedExportRequest,
    ) -> CallResult<Answer<MovePackage, Refused>>;

    /// The destination refuses a package whose header names other parts than
    /// the request, so an accepted import moved the messages after its border.
    async fn import_sealed(
        &self,
        request: &SealedImportRequest,
    ) -> CallResult<Answer<SealedImport, Refused>>;

    /// Lift the freeze of the old chat, or drop the new chat that was staged.
    async fn abort_sealed(
        &self,
        chat: &Chat,
        request: &SealedMoveCall,
    ) -> CallResult<Answer<(), Refused>>;

    async fn install_sealed_view(
        &self,
        switch_id: &str,
        destination: &Chat,
        request: &InstallViewRequest,
    ) -> CallResult<Answer<(), Refused>>;

    /// Drop the exported package, which holds a copy of the messages in use.
    async fn release_package(
        &self,
        source: &RunnerHeadBinding,
        package_id: &str,
    ) -> CallResult<Answer<(), Refused>>;

    /// Close the old session for good once the new one runs. Its parts stay.
    async fn leave(
        &self,
        source: &RunnerHeadBinding,
        request: &SealedMoveCall,
    ) -> CallResult<Answer<(), Refused>>;
}

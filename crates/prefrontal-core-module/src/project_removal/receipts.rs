//! Acting on Agents and Projects' project removal receipts.
//!
//! A receipt records the reviews the person saw and the groups they selected.
//! This computer acts on the one entry that names module `prefrontal`, its own
//! machine id and scope `this_computer`, and only when the entry's digest is a
//! review kept here, unexpired, for the same project, and every selected group
//! is in it. The decision and every chat to delete are written in one store
//! record per `removal_id` before any runner call, so a receipt read again is
//! never acted on twice. Each chat is released only while the runner still
//! holds the reviewed revision; a chat that changed, is running, or can't be
//! checked is kept.

use std::{collections::HashMap, path::Path, sync::Arc, time::Duration};

use cortexkit_role_llm_runner::session_retention::ReleaseState;
use prefrontal_base::{
    bus::entorhinal_changes::Refresh,
    entorhinal_sessions::{SessionService, SubcSessionService},
    llm_runner_consumer::LlmRunnerConsumerError,
};
use prefrontal_core_store::{project_removal::ReviewState, AlfonsoCoreStore};
use subc_client_rs::CallError;

use super::*;
use crate::app_operation::quick_sessions::{self, Service as QuickService};

#[cfg(test)]
mod release_expect_tests;

/// The module id a receipt entry names for this module's review.
const MODULE: &str = prefrontal_core::MODULE_ID;
/// Magic Context, whose records of each deleted chat are erased with it.
const MAGIC_CONTEXT: &str = "magic-context";
const RECEIPTS: &str = "project.removal_receipts";
/// First wait before retrying a removal with chats left to delete; doubled
/// per pass up to [`MAX_RETRY`].
const FIRST_RETRY: Duration = Duration::from_secs(2);
const MAX_RETRY: Duration = Duration::from_secs(5 * 60);

#[derive(Debug, Deserialize)]
pub(super) struct Receipt {
    removal_id: String,
    project_id: String,
    #[serde(default)]
    owners: Vec<Owner>,
}

#[derive(Debug, Deserialize)]
struct Owner {
    computer: String,
    module: String,
    scope: String,
    review_digest: String,
    #[serde(default)]
    selected: Vec<String>,
}

/// Why a selected group was not acted on.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Verdict {
    ReviewExpired,
    NotReviewedHere,
    ReviewMismatch,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum ChatState {
    Pending,
    Deleted,
    AlreadyGone,
    /// Progress counts the chat as deleted, but there is no recognized success
    /// reply to the release of the reviewed chat.
    Unconfirmed,
    KeptChanged,
}

impl ChatState {
    pub(super) fn counts_as_deleted(self) -> bool {
        matches!(self, Self::Deleted | Self::AlreadyGone | Self::Unconfirmed)
    }
}

#[derive(Debug, Deserialize, Serialize)]
pub(super) struct PlannedChat {
    pub(super) chat: ChatRef,
    pub(super) revision: Revision,
    /// Where a worker chat's runner route is opened; quick sessions carry
    /// their own folder.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    workdir: Option<String>,
    pub(super) state: ChatState,
}

#[derive(Debug, Deserialize, Serialize)]
pub(super) struct GroupOutcome {
    pub(super) group: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) verdict: Option<Verdict>,
    #[serde(default)]
    pub(super) chats: Vec<PlannedChat>,
}

/// The stored record for one `removal_id`.
#[derive(Debug, Deserialize, Serialize)]
pub(super) struct Removal {
    pub(super) project_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) review_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) review_digest: Option<String>,
    pub(super) groups: Vec<GroupOutcome>,
}

impl Removal {
    fn pending(&self) -> bool {
        self.groups
            .iter()
            .flat_map(|group| &group.chats)
            .any(|chat| chat.state == ChatState::Pending)
    }

    fn json(&self) -> String {
        serde_json::to_string(self).expect("removal record serializes")
    }
}

/// The runner's answer to a release that carries the reviewed revision.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Release {
    /// The runner accepted the release.
    Released,
    /// The runner answered the expected release as `absent`.
    Absent,
    /// The runner reported a gone session or an unrecognized success state.
    Unconfirmed,
    /// Kept: the revision changed, work is active, paused or queued, or the
    /// runner can't check the revision.
    Changed,
    /// No answer, or a refusal that may pass; tried again later.
    Failed,
}

impl Release {
    pub(super) fn refused(code: &str) -> Self {
        match code {
            "revision_changed" | "run_active" | "invalid_params" => Self::Changed,
            // A gone chat needs no release; its Magic Context records still do.
            "unknown_session" | "session_not_found" | "session_gone" | "session_deleted"
            | "expired" => Self::Unconfirmed,
            _ => Self::Failed,
        }
    }

    fn finished(self) -> Option<ChatState> {
        match self {
            Self::Released => Some(ChatState::Deleted),
            Self::Absent => Some(ChatState::AlreadyGone),
            Self::Unconfirmed => Some(ChatState::Unconfirmed),
            Self::Changed => Some(ChatState::KeptChanged),
            Self::Failed => None,
        }
    }

    pub(super) fn quick_answer(answer: &Value) -> Self {
        if let Some(error) = answer.get("error") {
            return Self::refused(error["code"].as_str().unwrap_or_default());
        }
        serde_json::from_value::<ReleaseState>(answer["result"]["state"].clone())
            .map(Self::from)
            .unwrap_or(Self::Failed)
    }
}

impl From<ReleaseState> for Release {
    fn from(state: ReleaseState) -> Self {
        match state {
            ReleaseState::Absent => Self::Absent,
            ReleaseState::Deleted | ReleaseState::Pending => Self::Released,
            // Status already counts these replies as terminal. Do not send
            // an unrecognized outcome to Chat Views as proof of deletion.
            _ => Self::Unconfirmed,
        }
    }
}

#[subc_client_rs::async_trait]
pub(super) trait RemovalPort: Send + Sync {
    fn now_ms(&self) -> i64 {
        prefrontal_base::clock::now_ms()
    }
    /// Every receipt entry Agents and Projects shows this module.
    async fn receipts(&self) -> Result<Vec<Receipt>, ErrorBody>;
    async fn worker_erase_supported(&self) -> bool;
    async fn release_quick(&self, row: &StoredSession, expect: &Revision) -> Release;
    async fn release_worker(&self, chat: &ChatRef, workdir: &str, expect: &Revision) -> Release;
    async fn erase_worker(&self, chat: &ChatRef) -> Result<(), ErrorBody>;
    /// Run `session.delete`'s remaining steps for a released quick session.
    fn cleanup_quick(&self, id: String);
}

pub(super) struct Removals {
    pub(super) store: Arc<AlfonsoCoreStore>,
    pub(super) quick: Arc<QuickService>,
    pub(super) port: Arc<dyn RemovalPort>,
}

pub(crate) fn spawn_receipts(
    state: &CoreState,
    wake: Arc<Refresh>,
    closed: impl std::future::Future<Output = ()> + Send + 'static,
) -> tokio::task::JoinHandle<()> {
    let quick = Arc::clone(quick_sessions::service(state));
    let manager = state.manager.clone();
    let removals = Removals {
        store: Arc::clone(&state.store),
        quick: Arc::clone(&quick),
        port: Arc::new(LiveRemoval {
            entorhinal: SubcSessionService {
                catalog_consumer: manager.catalog_consumer(),
                project_root: manager
                    .connection_file()
                    .parent()
                    .unwrap_or_else(|| Path::new("."))
                    .to_path_buf(),
                connection_file: manager.connection_file().to_path_buf(),
            },
            manager,
            quick,
        }),
    };
    tokio::spawn(async move {
        tokio::select! {
            _ = closed => {},
            _ = removals.follow(&wake) => {},
        }
    })
}

impl Removals {
    async fn follow(&self, wake: &Refresh) {
        let mut retry = FIRST_RETRY;
        loop {
            if self.pass().await {
                tokio::select! {
                    _ = wake.wait() => {},
                    _ = tokio::time::sleep(retry) => {},
                }
                retry = (retry * 2).min(MAX_RETRY);
            } else {
                retry = FIRST_RETRY;
                wake.wait().await;
            }
        }
    }

    /// Read the receipts, record any not seen before, then work on every
    /// removal with chats left. Returns whether something is left to retry.
    pub(super) async fn pass(&self) -> bool {
        let mut retry = false;
        match self.port.receipts().await {
            Ok(receipts) => {
                for receipt in receipts {
                    if let Err(error) = self.record(&receipt) {
                        tracing::warn!(%error, removal_id = %receipt.removal_id, "project removal receipt not recorded");
                        retry = true;
                    }
                }
            }
            Err(error) => {
                tracing::warn!(code = %error.code, "project removal receipts unreadable");
                retry = true;
            }
        }
        let pending = match self.store.pending_project_removals() {
            Ok(pending) => pending,
            Err(error) => {
                tracing::warn!(%error, "project removals unreadable");
                return true;
            }
        };
        for (removal_id, json) in pending {
            let Ok(removal) = serde_json::from_str::<Removal>(&json) else {
                tracing::warn!(%removal_id, "project removal record unreadable");
                continue;
            };
            match self.run(&removal_id, removal).await {
                Ok(left) => retry |= left,
                Err(error) => {
                    tracing::warn!(%error, %removal_id, "project removal progress not saved");
                    retry = true;
                }
            }
        }
        retry
    }

    fn record(&self, receipt: &Receipt) -> Result<(), CoreStoreError> {
        if self
            .store
            .project_removal_outcome(&receipt.removal_id)?
            .is_some()
        {
            return Ok(());
        }
        let computer = self
            .store
            .ensure_local_machine_binding()
            .map_err(|error| CoreStoreError::new(error.to_string()))?
            .machine_id;
        let removal = plan(&self.store, receipt, &computer, self.port.now_ms())?;
        self.store.record_project_removal(
            &receipt.removal_id,
            &removal.json(),
            removal.pending(),
        )?;
        Ok(())
    }

    /// Work on each chat still pending. Returns whether any is left.
    async fn run(&self, removal_id: &str, mut removal: Removal) -> Result<bool, CoreStoreError> {
        let mut erase_supported = None;
        for group in 0..removal.groups.len() {
            for index in 0..removal.groups[group].chats.len() {
                let planned = &removal.groups[group].chats[index];
                if planned.state != ChatState::Pending {
                    continue;
                }
                let chat = planned.chat.clone();
                let revision = planned.revision.clone();
                if removal.groups[group].group == Group::QuickSessions.id() {
                    self.remove_quick(removal_id, &mut removal, (group, index), &chat, &revision)
                        .await?;
                    continue;
                }
                let supported = match erase_supported {
                    Some(supported) => supported,
                    None => *erase_supported.insert(self.port.worker_erase_supported().await),
                };
                let workdir = removal.groups[group].chats[index].workdir.clone();
                let state = match workdir {
                    // Magic Context would keep its records of the chat; keep the chat too.
                    _ if !supported => Some(ChatState::KeptChanged),
                    None => Some(ChatState::KeptChanged),
                    Some(workdir) => {
                        match self.port.release_worker(&chat, &workdir, &revision).await {
                            Release::Changed => Some(ChatState::KeptChanged),
                            Release::Failed => None,
                            // Even when the runner chat is already gone, Magic
                            // Context may still have records of it to erase.
                            release => match self.port.erase_worker(&chat).await {
                                Ok(()) => release.finished(),
                                Err(error) if error.code == "not_a_session" => {
                                    tracing::warn!(session_id = %chat.session_id, "Magic Context refused chat.erase for a released worker chat: not_a_session");
                                    release.finished()
                                }
                                Err(_) => None,
                            },
                        }
                    }
                };
                if let Some(state) = state {
                    removal.groups[group].chats[index].state = state;
                    self.store.update_project_removal(
                        removal_id,
                        &removal.json(),
                        removal.pending(),
                    )?;
                }
            }
        }
        Ok(removal.pending())
    }

    async fn remove_quick(
        &self,
        removal_id: &str,
        removal: &mut Removal,
        (group, index): (usize, usize),
        chat: &ChatRef,
        revision: &Revision,
    ) -> Result<(), CoreStoreError> {
        let find = || {
            self.store
                .quick_session_for_chat(&chat.runner, &chat.harness, &chat.session_id)
        };
        let Some(row) = find()? else {
            // A separate delete may be under way. Without a row to release,
            // this removal has no answer from the runner for the reviewed chat.
            removal.groups[group].chats[index].state = ChatState::Unconfirmed;
            return self.store.update_project_removal(
                removal_id,
                &removal.json(),
                removal.pending(),
            );
        };
        // `session.delete` holds this lock for its runner step too.
        let _session = self.quick.lock("session", &row.id).await;
        let Some(row) = find()? else {
            removal.groups[group].chats[index].state = ChatState::Unconfirmed;
            return self.store.update_project_removal(
                removal_id,
                &removal.json(),
                removal.pending(),
            );
        };
        match self.port.release_quick(&row, revision).await {
            Release::Failed => Ok(()),
            Release::Changed => {
                removal.groups[group].chats[index].state = ChatState::KeptChanged;
                self.store
                    .update_project_removal(removal_id, &removal.json(), removal.pending())
            }
            release => {
                removal.groups[group].chats[index].state =
                    release.finished().expect("release is terminal");
                let json = removal.json();
                let pending = removal.pending();
                let key = format!("project-removal:{removal_id}:{}", row.id);
                self.quick
                    .changed(&row.id, true, || {
                        self.store.remove_released_quick_session(
                            removal_id, &json, pending, &row.id, &key,
                        )
                    })
                    .map_err(|error| CoreStoreError::new(error.message))?;
                self.port.cleanup_quick(row.id);
                Ok(())
            }
        }
    }
}

/// Decide what a receipt asks of this computer.
pub(super) fn plan(
    store: &AlfonsoCoreStore,
    receipt: &Receipt,
    computer: &str,
    now_ms: i64,
) -> Result<Removal, CoreStoreError> {
    let mut removal = Removal {
        project_id: receipt.project_id.clone(),
        review_id: None,
        review_digest: None,
        groups: Vec::new(),
    };
    let Some(entry) = receipt
        .owners
        .iter()
        .find(|owner| owner.module == MODULE && owner.computer == computer && owner.scope == SCOPE)
    else {
        return Ok(removal);
    };
    removal.review_digest = Some(entry.review_digest.clone());
    let verdict = |verdict| {
        entry
            .selected
            .iter()
            .map(|group| GroupOutcome {
                group: group.clone(),
                verdict: Some(verdict),
                chats: Vec::new(),
            })
            .collect()
    };
    let review = match store.project_removal_review_state(&entry.review_digest, now_ms)? {
        ReviewState::Kept {
            project_id,
            review_json,
        } if project_id == receipt.project_id => {
            serde_json::from_str::<KeptReview>(&review_json)
                .map_err(|error| CoreStoreError::new(error.to_string()))?
        }
        ReviewState::Expired { project_id } if project_id == receipt.project_id => {
            removal.groups = verdict(Verdict::ReviewExpired);
            return Ok(removal);
        }
        _ => {
            removal.groups = verdict(Verdict::NotReviewedHere);
            return Ok(removal);
        }
    };
    removal.review_id = Some(review.review_id.clone());
    let reviewed = |id: &str| review.groups.iter().find(|group| group.group.id() == id);
    if !entry.selected.iter().all(|id| reviewed(id).is_some()) {
        removal.groups = verdict(Verdict::ReviewMismatch);
        return Ok(removal);
    }
    let mut workdirs = HashMap::new();
    if entry
        .selected
        .iter()
        .any(|id| id == Group::WorkerChats.id())
    {
        for worker in store.project_removal_chats(&receipt.project_id)?.1 {
            workdirs.insert(
                (worker.runner, worker.harness, worker.session),
                worker.workdir,
            );
        }
    }
    for id in &entry.selected {
        let group = reviewed(id).expect("every selected group was checked");
        let chats = group
            .items
            .iter()
            .map(|item| {
                let workdir = (group.group == Group::WorkerChats)
                    .then(|| {
                        workdirs
                            .get(&(
                                item.chat.runner.clone(),
                                item.chat.harness.clone(),
                                item.chat.session_id.clone(),
                            ))
                            .cloned()
                    })
                    .flatten();
                // A worker chat no longer listed for the project can't be
                // placed on its runner route, so it is kept.
                let state = if group.group == Group::WorkerChats && workdir.is_none() {
                    ChatState::KeptChanged
                } else {
                    ChatState::Pending
                };
                PlannedChat {
                    chat: item.chat.clone(),
                    revision: item.revision.clone(),
                    workdir,
                    state,
                }
            })
            .collect();
        removal.groups.push(GroupOutcome {
            group: id.clone(),
            verdict: None,
            chats,
        });
    }
    Ok(removal)
}

struct LiveRemoval {
    manager: Arc<ManagerRuntime>,
    quick: Arc<QuickService>,
    entorhinal: SubcSessionService,
}

#[derive(Deserialize)]
struct ReceiptsReply {
    result: ReceiptList,
}

#[derive(Deserialize)]
struct ReceiptList {
    receipts: Vec<Receipt>,
}

#[subc_client_rs::async_trait]
impl RemovalPort for LiveRemoval {
    async fn receipts(&self) -> Result<Vec<Receipt>, ErrorBody> {
        let bytes = self.entorhinal.call(RECEIPTS, json!({})).await?;
        serde_json::from_slice::<ReceiptsReply>(&bytes)
            .map(|reply| reply.result.receipts)
            .map_err(|error| ErrorBody::new("receipts_unreadable", error.to_string()))
    }

    async fn worker_erase_supported(&self) -> bool {
        self.manager
            .daemon_catalog_modules()
            .await
            .is_ok_and(|modules| mc_worker_erase_supported(&modules))
    }

    async fn release_quick(&self, row: &StoredSession, expect: &Revision) -> Release {
        let answer = QuickRuntime(&self.manager)
            .call(
                row,
                &row.runner,
                json!({"method":"session.release","params":{"expect":expect}}),
                true,
                false,
            )
            .await;
        match answer {
            Err(CallError::Module(error)) => Release::refused(&error.code),
            Err(_) => Release::Failed,
            Ok(answer) => Release::quick_answer(&answer),
        }
    }

    async fn release_worker(&self, chat: &ChatRef, workdir: &str, expect: &Revision) -> Release {
        let Ok(consumer) = self
            .manager
            .work
            .llm_runner_consumer_for_placement(&placement(chat))
            .await
        else {
            return Release::Failed;
        };
        let expect = serde_json::to_value(expect).expect("revision serializes");
        match consumer
            .release_session_expecting(Path::new(workdir), &chat.session_id, expect)
            .await
        {
            Ok(state) => Release::from(state),
            Err(LlmRunnerConsumerError::Module { code, .. }) => Release::refused(&code),
            Err(_) => Release::Failed,
        }
    }

    async fn erase_worker(&self, chat: &ChatRef) -> Result<(), ErrorBody> {
        quick_sessions::live::erase_worker_chat(
            &self.manager,
            MAGIC_CONTEXT,
            &chat.harness,
            &chat.session_id,
        )
        .await
    }

    fn cleanup_quick(&self, id: String) {
        quick_sessions::cleanup_after_removal(
            Arc::clone(&self.quick),
            Arc::clone(&self.manager),
            id,
        );
    }
}

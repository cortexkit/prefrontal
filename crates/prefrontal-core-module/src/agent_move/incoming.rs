use std::fs::File;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use cortexkit_role_agent_data::{
    errors::{BusyDetail, BusyRef, Detail, ErrorBody, RefusalCode},
    import::{ImportReply, ImportedItem},
    refs::{CutId, Refs},
    request::CutRequest,
    step::Step,
    EmptyReply,
};
use prefrontal_core_store::{
    agent_move::{
        IncomingRefusal, IncomingStage, IncomingStep, MoveCheckoutPlan, MoveContent, MoveHeader,
        MoveImport, RoomsToldUse,
    },
    runner_head::RunnerHeadBinding,
    AlfonsoCoreStore,
};
use serde_json::Value;
use sha2::{Digest, Sha256};

use super::{
    door, invalid_state, private_files, session_ref, stream, unavailable, value, MoveDoor, REF_KIND,
};

#[async_trait::async_trait]
pub trait MoveReceiver: Send + Sync {
    fn prepared_plan(&self, agent: &str) -> Result<PathBuf, ErrorBody>;
    async fn checkout(&self, header: &MoveHeader) -> Result<String, ErrorBody>;
    async fn preflight(
        &self,
        header: &MoveHeader,
        content: &MoveContent,
        root: &str,
    ) -> Result<MoveCheckoutPlan, ErrorBody>;
    async fn compose(&self, binding: &RunnerHeadBinding) -> Result<MoveCheckoutPlan, ErrorBody>;
    async fn resume(&self, binding: &RunnerHeadBinding) -> Result<bool, ErrorBody>;
    async fn adopt(&self, binding: &RunnerHeadBinding) -> Result<MoveAdoption, ErrorBody>;
    /// Whether Agents and Projects can have sealed parts on its list of a
    /// Fonso's data right now.
    async fn registry_takes_sealed_parts(&self) -> bool {
        false
    }
    async fn lift_source_session_hold(&self, _agent: &str) -> Result<(), ErrorBody> {
        Ok(())
    }
    /// The agent's head scope row changed; publish it before the next runner call.
    fn scope_changed(&self) {}
    async fn activated(&self, _binding: &RunnerHeadBinding) {}
    async fn refreshed_after_restore(&self, _binding: &RunnerHeadBinding) {}
}

/// The scope a runner froze for a session it already holds: the ref and
/// epoch its `scope_owner_mismatch` refusal names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FrozenHeadScope {
    pub scope_ref: String,
    pub scope_epoch: u64,
}

/// How the destination runner took the moved head's pinned plan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MoveAdoption {
    /// The runner adopted the head under the plan.
    Taken,
    /// A runner that already held the head from its own half of the move
    /// holds the plan as the session's pending change, at this generation. The
    /// generation continues the ones the session accepted on the source
    /// computer, so later refreshes from this computer must go above it.
    Pending { generation: u64 },
    /// A runner that already holds the head refused the plan because the
    /// session is frozen under this computer's module's scope from the source
    /// computer, with another ref. Only a runner without `harness.host_start`
    /// answers this: a host-started session takes its ref from the route that
    /// starts it here.
    ScopeFrozenElsewhere(FrozenHeadScope),
    /// The runner took nothing, because a module of the plan changed its tools
    /// or texts since the plan was composed. It would refuse the same plan every
    /// time. Holds the runner's message.
    PlanStale(String),
    /// The runner doesn't have this chat. Holds the runner's message.
    SessionMissing(String),
}

/// What became of the pinned plan that was handed to the runner.
enum PlanTaken {
    At(i64),
    Stale(String),
    Missing(String),
}

/// The frozen scope a runner's `scope_owner_mismatch` refusal names, when that
/// scope belongs to this module. `None` for any other refusal or owner.
pub(crate) fn frozen_core_scope(error: &subc_protocol::ErrorBody) -> Option<FrozenHeadScope> {
    if error.code != cortexkit_role_llm_runner::errors::SCOPE_OWNER_MISMATCH {
        return None;
    }
    let detail = error.detail.as_ref()?;
    let owner = prefrontal_core::module_name!("reserved:", "");
    if detail.get("kind")?.as_str()? != "scoped" || detail.get("owner")?.as_str()? != owner {
        return None;
    }
    let scope_ref = detail.get("ref")?.as_str().filter(|r| !r.is_empty())?;
    Some(FrozenHeadScope {
        scope_ref: scope_ref.to_owned(),
        scope_epoch: detail.get("scope_epoch")?.as_u64()?,
    })
}

pub fn archived_session_gone(error: &subc_protocol::ErrorBody) -> bool {
    error.code == "session_released"
        || error.code == "plan_drift"
            && error
                .detail
                .as_ref()
                .and_then(|detail| detail.get("applied"))
                == Some(&Value::Null)
}

/// The runner holds the chat, with another plan than the one it was offered. Model Runner
/// compares an adoption with the chat's first plan, so any later change of plan ends here.
/// It names no plan for a chat that began without one. Only a runner that starts a program
/// could answer that for a chat it doesn't have.
pub fn chat_has_another_plan(error: &subc_protocol::ErrorBody, starts_host: bool) -> bool {
    error.code == "plan_drift"
        && !archived_session_gone(error)
        && (!starts_host
            || error.detail.as_ref().is_some_and(|detail| {
                ["frozen", "applied"]
                    .iter()
                    .any(|plan| detail[plan].is_string())
            }))
}

pub(crate) fn participant_failed(reason: impl Into<String>) -> ErrorBody {
    ErrorBody::new(RefusalCode::ParticipantFailed, reason)
}

pub(crate) fn session_missing(error: &subc_protocol::ErrorBody) -> bool {
    error.code == "session_unknown" || archived_session_gone(error)
}

pub(crate) fn busy(agent: &str, code: &str, reason: impl Into<String>) -> ErrorBody {
    let reason = reason.into();
    ErrorBody::with_typed_detail(
        Detail::Busy(BusyDetail::new(vec![BusyRef::new(
            REF_KIND, agent, &reason,
        )
        .with_reason_code(code)])),
        reason,
    )
}

fn refused(agent: &str, refused: IncomingRefusal) -> ErrorBody {
    use IncomingRefusal::*;
    match refused {
        IdentityBehind => busy(
            agent,
            "identity_replica_behind",
            format!("Agent {agent} has not reached this computer's identity replica yet."),
        ),
        IdentityChanged => participant_failed(format!(
            "Agent {agent} is retired, or no longer belongs to the project or workspace it had when the move began."
        )),
        FlipInProgress => busy(
            agent,
            "residence_flip",
            format!("Agent {agent} already has a residence flip in progress."),
        ),
        Reserved => busy(
            agent,
            "incoming_move",
            format!("Agent {agent} is already in another move."),
        ),
        LiveState => ErrorBody::new(
            RefusalCode::LocalAdvanced,
            format!("Agent {agent} already has local head state on this computer."),
        ),
        Collision(row) => ErrorBody::new(
            RefusalCode::LocalAdvanced,
            format!(
                "Agent {agent} has a conflicting {} row {} on this computer.",
                row.table, row.key
            ),
        ),
        CutChanged => invalid_state(cortexkit_role_agent_data::errors::InvalidStateDetail::new(
            Step::Aborted,
        )),
        PreparedPlan(path) => participant_failed(format!(
            "A runner-head prepared plan already exists at {path}."
        )),
        ArchiveSource => door::damaged(
            "This archive does not match the record this computer kept when it archived the agent, so it cannot be restored here.",
        ),
    }
}

fn existing_file(path: &Path) -> io::Result<Option<String>> {
    match std::fs::symlink_metadata(path) {
        Ok(_) => Ok(Some(path.display().to_string())),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err),
    }
}

pub(super) struct ReceiverOp<'a> {
    pub store: &'a AlfonsoCoreStore,
    pub door: &'a dyn MoveDoor,
    pub receiver: &'a dyn MoveReceiver,
    pub artifact_root: &'a Path,
    pub agent: &'a str,
    pub cut: &'a str,
    pub source_cut: Option<&'a str>,
    pub refs: &'a Refs,
    pub request: &'a Value,
    pub now: i64,
}

impl ReceiverOp<'_> {
    pub(super) async fn import(&self) -> Result<Value, ErrorBody> {
        let session = session_ref(self.agent, self.source_cut.unwrap_or(self.cut));
        let (session, sealed) = match door::download(self.door, self.cut, &session).await {
            Ok(sealed) => (session, sealed),
            Err(error) if self.source_cut.is_none() && error.cut_item_missing => {
                // A legacy same-computer restore omits the source cut but uses the archived stream.
                let Some((_, archive_session)) = self
                    .store
                    .agent_move_archive_export(self.agent)
                    .map_err(unavailable)?
                else {
                    return Err(error.error);
                };
                let sealed = door::download(self.door, self.cut, &archive_session)
                    .await
                    .map_err(|err| err.error)?;
                (archive_session, sealed)
            }
            Err(error) => return Err(error.error),
        };
        let door::SealedStream {
            bytes,
            digest,
            source_cut,
        } = sealed;
        let (expected_cut, other_cut) = match self.source_cut {
            Some(requested) if source_cut.as_deref() == Some(requested) => (requested, None),
            Some(_) => return Err(stream::wrong_move()),
            None => (self.cut, source_cut.as_deref()),
        };
        let stream::Decoded {
            header,
            content,
            private_blobs,
            ..
        } = stream::decode(&bytes, self.agent, expected_cut, other_cut)?;
        let incoming = MoveImport {
            cut: self.cut,
            len: bytes.len() as u64,
            digest: &digest,
        };
        let _head = crate::runner_head_refresh::head_lock(self.agent).await;
        if let Some(reply) = self.replay("agent_data.import")? {
            return Ok(reply);
        }
        self.store
            .check_move_import(&header, &content, &incoming, self.now)
            .map_err(unavailable)?
            .map_err(|err| refused(self.agent, err))?;
        let root = self.receiver.checkout(&header).await?;
        let prepared = self.receiver.prepared_plan(self.agent)?;
        if let Some(path) = existing_file(&prepared).map_err(unavailable)? {
            return Err(refused(self.agent, IncomingRefusal::PreparedPlan(path)));
        }
        let plan = self.receiver.preflight(&header, &content, &root).await?;
        // Keep the set of staged digests stable during the artifact sweep.
        let _guard = lifecycle_lock(self.artifact_root)?;
        let dir = self.artifact_root.join(".agent-moves");
        prefrontal_base::private_state::create_private_dir(&dir).map_err(unavailable)?;
        let mut file = tempfile::Builder::new()
            .prefix(prefrontal_core_store::agent_move::CUT_SPOOL_PREFIX)
            .rand_bytes(prefrontal_core_store::agent_move::CUT_SPOOL_RANDOM_LEN)
            .tempfile_in(&dir)
            .map_err(unavailable)?;
        file.write_all(&bytes).map_err(unavailable)?;
        let path = super::files::stage(file).map_err(unavailable)?;
        let staged_name = path
            .file_name()
            .and_then(|name| name.to_str())
            .expect("ASCII staging name")
            .to_owned();
        let reply = value(ImportReply::new(vec![ImportedItem::new(
            session,
            bytes.len() as u64,
            &digest,
        )]));
        let stage = IncomingStage {
            step: IncomingStep::Staged,
            staged_name,
            plan,
            resume_head: false,
        };
        if let Err(error) = private_files::incoming::stage(
            self.store,
            self.cut,
            self.agent,
            Path::new(&root),
            content.private_files(),
            &private_blobs,
        ) {
            let _ = std::fs::remove_file(path);
            private_files::cancel(self.store, self.cut, self.agent);
            return Err(unavailable(error));
        }
        let result = self
            .store
            .stage_move_import(
                &header,
                &content,
                &stage,
                &incoming,
                &value(self.refs),
                self.request,
                &reply,
                self.now,
            )
            .map_err(unavailable)
            .and_then(|result| result.map_err(|err| refused(self.agent, err)));
        if let Err(err) = result {
            let _ = std::fs::remove_file(path);
            private_files::cancel(self.store, self.cut, self.agent);
            return Err(err);
        }
        if !stage.plan.missing_tool_providers.is_empty() {
            tracing::info!(agent_id = self.agent, cut_id = self.cut,
                modules = ?stage.plan.missing_tool_providers, "move imported; these tool providers are missing here, and their tools return when they are installed");
        }
        Ok(reply)
    }

    pub(super) async fn activate(&self) -> Result<Value, ErrorBody> {
        let head = crate::runner_head_refresh::head_lock(self.agent).await;
        if let Some(reply) = self.replay("agent_data.activate")? {
            return Ok(reply);
        }
        let stage = self
            .store
            .agent_move_incoming(self.cut)
            .map_err(unavailable)?
            .ok_or_else(|| refused(self.agent, IncomingRefusal::CutChanged))?;
        // A successful import recorded the requested source only after the
        // sealed reply and header agreed with it.
        let imported = self
            .store
            .agent_move_reply(self.cut, "agent_data.import")
            .map_err(unavailable)?;
        let imported_source = imported
            .and_then(|(request, _)| serde_json::from_value::<CutRequest>(request).ok())
            .and_then(|request| request.source_cut_id);
        if self.source_cut != imported_source.as_ref().map(CutId::as_str) {
            return Err(stream::wrong_move());
        }
        if stage.step == IncomingStep::Staged {
            self.install(&stage)?;
        }
        private_files::incoming::activate(self.store, self.cut, self.agent, self.now)
            .map_err(unavailable)?;
        let move_ = AdoptingMove {
            store: self.store,
            receiver: self.receiver,
            agent: self.agent,
            cut: self.cut,
            now: self.now,
        };
        let (reply, binding, resumed) = move_.finish(self.request, false).await?;
        drop(head);
        if resumed {
            self.receiver.refreshed_after_restore(&binding).await;
        }
        clean(self.store, self.artifact_root);
        private_files::reconcile_one(self.store, self.cut, self.agent, self.now);
        Ok(reply)
    }

    fn replay(&self, op: &str) -> Result<Option<Value>, ErrorBody> {
        super::replay(self.store, self.cut, op, self.request)
    }

    fn install(&self, stage: &IncomingStage) -> Result<(), ErrorBody> {
        let cut = self
            .store
            .agent_move_cut(self.cut)
            .map_err(unavailable)?
            .ok_or_else(|| refused(self.agent, IncomingRefusal::CutChanged))?;
        let path = self
            .artifact_root
            .join(".agent-moves")
            .join(&stage.staged_name);
        let bytes = std::fs::read(path).map_err(|err| door::damaged(err.to_string()))?;
        let digest = format!("{:x}", Sha256::digest(&bytes));
        if cut.stream_digest.as_deref() != Some(&digest) {
            return Err(door::damaged(
                "the staged cut no longer matches its sealed digest",
            ));
        }
        let header = self
            .store
            .agent_move_header(self.cut)
            .map_err(unavailable)?
            .ok_or_else(|| refused(self.agent, IncomingRefusal::CutChanged))?;
        // The sealed digest ties the staged bytes to the header verified at import.
        let staged = stream::decode(&bytes, self.agent, &header.cut_id, None)
            .map_err(|err| door::damaged(err.message))?;
        let prepared = self.receiver.prepared_plan(self.agent)?;
        let _guard = lifecycle_lock(self.artifact_root)?;
        if !self
            .store
            .agent_move_incoming(self.cut)
            .map_err(unavailable)?
            .is_some_and(|stage| stage.step == IncomingStep::Staged)
        {
            return Err(refused(self.agent, IncomingRefusal::CutChanged));
        }
        // An abort can race file publication. The garbage pass shares this lock
        // and only unlinks a digest no staged or live cut references.
        for (digest, data) in staged.blobs {
            publish(self.artifact_root, digest, data).map_err(unavailable)?;
        }
        let rooms_told = self
            .store
            .install_move_incoming(
                &staged.header,
                &staged.content,
                &MoveImport {
                    cut: self.cut,
                    len: bytes.len() as u64,
                    digest: &digest,
                },
                || existing_file(&prepared),
                self.now,
            )
            .map_err(unavailable)?
            .map_err(|err| refused(self.agent, err))?;
        let reason = match rooms_told {
            RoomsToldUse::Continues | RoomsToldUse::Archive => None,
            RoomsToldUse::Missing => Some("its old computer runs a version that doesn't say"),
            RoomsToldUse::OtherHub => Some("the hub was replaced since"),
        };
        if let Some(reason) = reason {
            tracing::warn!(
                agent_id = self.agent,
                cut_id = self.cut,
                "The moved head hears only new posts of its shared rooms: \
                 what it had been told of them isn't known, because {reason}"
            );
        }
        Ok(())
    }
}

struct AdoptingMove<'a> {
    store: &'a AlfonsoCoreStore,
    receiver: &'a dyn MoveReceiver,
    agent: &'a str,
    cut: &'a str,
    now: i64,
}

/// Retry arriving heads whose installed move survived restoration of the store.
pub async fn resume_restored_moves(
    store: &AlfonsoCoreStore,
    receiver: &dyn MoveReceiver,
    now: i64,
) -> Result<bool, prefrontal_core_store::CoreStoreError> {
    use prefrontal_core_store::{fonso_admission::FonsoWait, restored::RestoreStep};
    let moves = store.restored_adopting_moves()?;
    if moves.is_empty() {
        return Ok(false);
    }
    if !store
        .restored_marker()?
        .is_some_and(|m| m.is_done(RestoreStep::Machine))
    {
        return Ok(true);
    }
    let mut pending = false;
    for (cut, agent) in moves {
        let head = crate::runner_head_refresh::head_lock(&agent).await;
        match store.restored_fonso_home_wait(&agent)? {
            Some(FonsoWait::NotHere) => {
                store.discard_restored_adopting_move(&cut, &agent, now)?;
                receiver.scope_changed();
                continue;
            }
            Some(_) => {
                pending = true;
                continue;
            }
            None => (),
        }
        if store.restored_head_waits_for_folder(&agent)? {
            pending = true;
            continue;
        }
        if !store
            .agent_move_incoming(&cut)?
            .is_some_and(|stage| stage.step == IncomingStep::Adopting)
        {
            continue;
        }
        // Import and activate have the same parameters, including sourceCutId.
        let Some((request, _)) = store.agent_move_reply(&cut, "agent_data.import")? else {
            pending = true;
            tracing::warn!(cut, "restored move has no recorded import request");
            continue;
        };
        let move_ = AdoptingMove {
            store,
            receiver,
            agent: &agent,
            cut: &cut,
            now,
        };
        match move_.finish(&request, true).await {
            Ok((_, binding, resumed)) => {
                drop(head);
                if resumed {
                    receiver.refreshed_after_restore(&binding).await;
                }
            }
            Err(error) => {
                pending = true;
                tracing::warn!(cut, agent, %error.message, "restored move activation is still pending");
            }
        }
    }
    Ok(pending)
}

impl AdoptingMove<'_> {
    async fn finish(
        &self,
        request: &Value,
        restored: bool,
    ) -> Result<(Value, RunnerHeadBinding, bool), ErrorBody> {
        let (binding, resumed) = match self.adopt(restored).await {
            Ok(result) => result,
            Err(error) => {
                self.store
                    .remember_move_adopt_refusal(self.cut, &error.message)
                    .map_err(unavailable)?;
                return Err(busy(self.agent, "runner_adopt_pending", error.message));
            }
        };
        let reply = value(EmptyReply::new());
        if !self
            .store
            .finish_move_activation(self.cut, request, &reply, self.now)
            .map_err(unavailable)?
        {
            return Err(busy(
                self.agent,
                "runner_adopt_pending",
                "the installed move binding is not ready",
            ));
        }
        self.receiver.activated(&binding).await;
        Ok((reply, binding, resumed))
    }

    fn binding(&self) -> Result<RunnerHeadBinding, ErrorBody> {
        self.store
            .runner_head_binding(self.agent)
            .map_err(unavailable)?
            .ok_or_else(|| unavailable("the move has no installed runner binding"))
    }

    async fn adopt(&self, restored: bool) -> Result<(RunnerHeadBinding, bool), ErrorBody> {
        let mut resumed = self
            .store
            .agent_move_incoming(self.cut)
            .map_err(unavailable)?
            .ok_or_else(|| refused(self.agent, IncomingRefusal::CutChanged))?
            .resume_head;
        let mut binding = self.binding()?;
        if resumed && binding.adopted_at_ms.is_none() && !self.receiver.resume(&binding).await? {
            let session = if binding.harness == "broca" {
                format!("alfonso:head:{}:{}", self.agent, self.cut)
            } else {
                crate::runner_head_runtime::new_runner_session_id()
                    .map_err(|_| unavailable("Could not create a new chat session for the restored agent. Try the restore again."))?
            };
            if !self
                .store
                .replace_archived_move_head(self.cut, &session, self.now)
                .map_err(unavailable)?
            {
                return Err(unavailable(
                    "The restore changed while its new chat session was being recorded. Try the restore again.",
                ));
            }
            binding = self.binding()?;
            resumed = false;
        }
        if binding.adopted_at_ms.is_none() {
            // A stale plan is composed again once for each activation.
            let mut composed_again = false;
            let runner_generation = loop {
                if binding.plan_identity.is_empty() {
                    let plan = self.receiver.compose(&binding).await?;
                    if plan.identity.is_empty()
                        || !self
                            .store
                            .pin_rechecked_move_runner_plan(
                                self.cut,
                                &plan.plan,
                                &plan.identity,
                                plan.catalog_guard.as_ref(),
                                self.now,
                                plan.route_projection,
                            )
                            .map_err(unavailable)?
                    {
                        return Err(unavailable(
                            "the newly composed move plan could not be pinned",
                        ));
                    }
                    binding.plan_identity = plan.identity;
                    binding.plan = plan.plan;
                }
                match self.take_plan(&binding).await? {
                    PlanTaken::At(generation) => break generation,
                    PlanTaken::Missing(reason) => {
                        if restored {
                            self.store
                                .record_restored_move_chat_missing(self.cut, self.agent, self.now)
                                .map_err(unavailable)?;
                        }
                        return Err(unavailable(reason));
                    }
                    PlanTaken::Stale(reason) => {
                        let unpinned = self
                            .store
                            .unpin_move_runner_plan(self.cut, &binding.plan_identity)
                            .map_err(unavailable)?;
                        if !unpinned || std::mem::replace(&mut composed_again, true) {
                            return Err(unavailable(reason));
                        }
                        binding = self.binding()?;
                    }
                }
            };
            if !self
                .store
                .confirm_move_adopt(
                    self.cut,
                    &binding.plan_identity,
                    runner_generation,
                    self.now,
                )
                .map_err(unavailable)?
            {
                return Err(unavailable(
                    "the move binding changed before adoption confirmed",
                ));
            }
        }
        Ok((binding, resumed))
    }

    /// Hand the runner the pinned plan. A runner that already holds the head
    /// may refuse it because the session is frozen under this module's scope
    /// from the source computer: re-key the local head scope to that frozen
    /// ref, publish it, and try once more.
    ///
    /// Returns the generation the runner holds the plan at, or 0 when it
    /// adopted the head without one.
    async fn take_plan(&self, binding: &RunnerHeadBinding) -> Result<PlanTaken, ErrorBody> {
        let frozen = match self.receiver.adopt(binding).await? {
            MoveAdoption::Taken => return Ok(PlanTaken::At(0)),
            MoveAdoption::Pending { generation } => {
                return runner_generation(generation).map(PlanTaken::At)
            }
            MoveAdoption::PlanStale(reason) => return Ok(PlanTaken::Stale(reason)),
            MoveAdoption::SessionMissing(reason) => return Ok(PlanTaken::Missing(reason)),
            MoveAdoption::ScopeFrozenElsewhere(frozen) => frozen,
        };
        if !self
            .store
            .adopt_frozen_head_scope(self.agent, &frozen.scope_ref, frozen.scope_epoch, self.now)
            .map_err(unavailable)?
        {
            return Err(unavailable(format!(
                "the moved Fonso couldn't take over the session scope the runner kept from the source ({})",
                frozen.scope_ref
            )));
        }
        self.receiver.scope_changed();
        match self.receiver.adopt(binding).await? {
            MoveAdoption::Taken => Ok(PlanTaken::At(0)),
            MoveAdoption::Pending { generation } => {
                runner_generation(generation).map(PlanTaken::At)
            }
            MoveAdoption::PlanStale(reason) => Ok(PlanTaken::Stale(reason)),
            MoveAdoption::SessionMissing(reason) => Ok(PlanTaken::Missing(reason)),
            MoveAdoption::ScopeFrozenElsewhere(again) => Err(unavailable(format!(
                "the runner still refused the moved Fonso's session scope after it took over {} (epoch {})",
                again.scope_ref, again.scope_epoch
            ))),
        }
    }
}

fn runner_generation(generation: u64) -> Result<i64, ErrorBody> {
    i64::try_from(generation)
        .map_err(|_| unavailable("the runner reported a plan generation too large to store"))
}

pub(super) fn clean(store: &AlfonsoCoreStore, root: &Path) {
    if let Err(err) = prefrontal_base::artifacts_v2::collect_unreferenced_blobs_at(store, root) {
        tracing::warn!(?err, "agent move file cleanup will retry");
    }
}

fn lifecycle_lock(root: &Path) -> Result<File, ErrorBody> {
    prefrontal_base::artifacts_v2::blob_lifecycle_lock(root)
        .map_err(|err| unavailable(format!("{err:?}")))
}

fn publish(root: &Path, digest: &str, data: &[u8]) -> io::Result<()> {
    let path = prefrontal_base::artifacts_v2::cas_path(root, digest);
    let dir = path.parent().expect("a CAS file has a parent");
    prefrontal_base::private_state::create_private_dir(dir)?;
    match File::open(&path) {
        Ok(file) => {
            let mut hash = blake3::Hasher::new();
            hash.update_reader(file)?;
            if hash.finalize().to_hex().as_str() != digest {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "existing artifact bytes have the wrong digest",
                ));
            }
            return Ok(());
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(err) => return Err(err),
    }
    let mut file = tempfile::NamedTempFile::new_in(dir)?;
    file.write_all(data)?;
    super::files::publish(file, &path)
}

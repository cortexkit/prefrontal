//! Prefrontal's participant for Entorhinal agent moves.

mod door;
mod files;
pub mod incoming;
pub(crate) mod left_files;
mod private_files;
mod source_prepare;
pub mod source_scope;
mod stream;

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use cortexkit_role_agent_data::{
    busy::{BusyEntry, BusyReply, BusyState},
    describe::{sync_class, DescribeReply, Formats, Store, PREPARE_RECEIVER_READS},
    diverged::{DivergedEntry, DivergedReply, DivergedState},
    errors::{
        BusyDetail, BusyRef, Detail, ErrorBody, InvalidStateDetail, RefusalCode, UnknownRefDetail,
    },
    export::{ExportReply, ExportedItem},
    refs::{CutId, Ref, Refs},
    release::{ReleaseReply, ReleaseTarget},
    request::Request,
    status::StatusReply,
    step::{self, Step, StepRefusal},
    EmptyReply, Op,
};
use prefrontal_core_store::{
    agent_move::{DelegatedWork, MoveAdvanced, MoveRelease, MoveScopeStamp, PrepareSource},
    AlfonsoCoreStore,
};
use serde_json::{json, Value};

pub use cortexkit_role_agent_data::SERVICE_ID;
pub use door::{EngramDoor, MoveDoor, SealedReadError};
pub use incoming::{resume_restored_moves, MoveReceiver};
pub use source_scope::MoveScopeSync;

// Prefrontal's participant keys data by agent ID, not by a runner session.
const REF_KIND: &str = "agent";
const STREAM: &str = "reserved:prefrontal";
const STORE: &str = "prefrontal-agent";

/// The code of a chat whose older messages are in sealed parts. A runner answers
/// its own part of the same move with it, so the person reads one reason.
const SEALED_HISTORY: &str = cortexkit_role_llm_runner::errors::SEALED_HISTORY_NOT_CARRIED;
// It passes by itself within seconds after a switch, once Agents and Projects has
// the parts on its list (`sealed_part_registration`). An older version of that
// module has no such list.
const SEALED_HISTORY_TEXT: &str = "This Fonso switched harness, and its older messages aren't on the list of what a move or an archive takes along yet. Try again in a minute. If it stays this way, update CortexKit on this computer.";

/// The code while a hire or a retirement that the Fonso proposed isn't finished.
const HIRE_PROPOSAL_OPEN: &str = "hire_proposal_open";

fn value(value: impl serde::Serialize) -> Value {
    serde_json::to_value(value).expect("agent-data types serialize")
}

fn unavailable(reason: impl std::fmt::Display) -> ErrorBody {
    ErrorBody::new(RefusalCode::Unavailable, reason.to_string())
}

fn invalid_state(detail: InvalidStateDetail) -> ErrorBody {
    ErrorBody::with_typed_detail(
        Detail::InvalidState(detail),
        "the request does not match the current move cut",
    )
}

fn unknown(r: &Ref) -> ErrorBody {
    ErrorBody::with_typed_detail(
        Detail::UnknownRef(UnknownRefDetail::new(&r.ref_kind, &r.r#ref)),
        "unknown agent data ref",
    )
}

fn reused() -> ErrorBody {
    ErrorBody::new(
        RefusalCode::IdReused,
        "this cut has a different request for the operation",
    )
}

fn step_of(state: Option<&prefrontal_core_store::agent_move::SourceCut>) -> Step {
    state
        .and_then(|state| serde_json::from_value(Value::String(state.step.clone())).ok())
        .unwrap_or(Step::None)
}

fn session_ref(agent: &str, cut: &str) -> String {
    use sha2::{Digest, Sha256};
    // The receiver must locate the sealed stream before it knows the runner session.
    format!("{:x}", Sha256::digest(format!("{STORE}:{agent}:{cut}")))[..32].to_owned()
}

fn delegated_work_reason(work: &DelegatedWork) -> String {
    let names = work
        .items
        .iter()
        .take(3)
        .map(|item| {
            let title: String = item
                .title
                .chars()
                .take(48)
                .map(|ch| if ch.is_whitespace() { ' ' } else { ch })
                .collect();
            format!("{}: {}", item.kind.as_str().replace('_', " "), title.trim())
        })
        .collect::<Vec<_>>()
        .join("; ");
    format!(
        "This Fonso still has delegated work open ({}): {names}. Finish, settle or cancel it, then move the Fonso.",
        work.total
    )
}

fn delegated_work_busy(work: &DelegatedWork) -> BusyEntry {
    const ENTRY_LIMIT: usize = 6 * 1024;
    let mut entry = BusyEntry::new(BusyState::Busy)
        .with_reason_code("delegated_work_open")
        .with_reason(delegated_work_reason(work));
    entry.detail = Some(json!({"open_work": [], "total": work.total, "truncated": true}));

    // Budget the whole entry, including JSON escaping and room for the truncation flag.
    let mut bytes = serde_json::to_vec(&entry)
        .expect("busy entry serializes")
        .len();
    let mut items = Vec::new();
    for item in &work.items {
        let item = prefrontal_base::agent_details::open_work_item(item);
        bytes += serde_json::to_vec(&item)
            .expect("work item serializes")
            .len()
            + usize::from(!items.is_empty());
        if bytes >= ENTRY_LIMIT {
            break;
        }
        items.push(item);
    }

    let detail = entry.detail.as_mut().unwrap().as_object_mut().unwrap();
    if items.len() as i64 == work.total {
        detail.remove("truncated");
    }
    detail.insert("open_work".into(), Value::Array(items));
    entry
}

/// The move status text Entorhinal shows when this computer refuses a move
/// because the agent's data here has advanced past the cut.
fn advanced_reason(advanced: MoveAdvanced) -> &'static str {
    match advanced {
        MoveAdvanced::HeldHere => "This Fonso is still running on this computer.",
        MoveAdvanced::MovingFromHere => {
            "Agent Coordination is already moving this Fonso from this computer."
        }
    }
}

/// The archive's sealed cut that a restore's `import` or `activate` names.
/// The agent-data decoder accepts `sourceCutId` only on `import`, `activate`
/// and `abort`; `abort` needs no source because it only drops staging.
fn source_cut(request: &Request) -> Option<&CutId> {
    match request {
        Request::Import(r) | Request::Activate(r) => r.source_cut_id.as_ref(),
        _ => None,
    }
}

pub async fn handle(
    store: Arc<AlfonsoCoreStore>,
    door: &dyn MoveDoor,
    receiver: Option<&dyn MoveReceiver>,
    artifact_root: &Path,
    caller: Option<&subc_protocol::Principal>,
    method: &str,
    params: &Value,
    now: i64,
) -> Result<Value, ErrorBody> {
    handle_with_scope_sync(
        store,
        door,
        receiver,
        artifact_root,
        caller,
        method,
        params,
        now,
        &source_scope::DaemonScopeSync,
    )
    .await
}

pub(crate) async fn abort_on_replaced_computer(
    store: &AlfonsoCoreStore,
    cut: &str,
    agent: &str,
    now: i64,
) -> Result<Option<String>, ErrorBody> {
    let root = crate::artifacts_v2::artifact_store_location();
    let _cut = source_prepare::lock(&root, cut).await;
    if let Some(status) = store
        .replaced_computer_move_status(cut)
        .map_err(unavailable)?
    {
        return Ok(Some(status.into()));
    }
    let refs = store.agent_move_cut(cut).map_err(unavailable)?.map_or_else(
        || json!([{"ref_kind":REF_KIND,"ref":agent}]),
        |row| row.refs,
    );
    let confirmed = source_scope::restore(
        store,
        agent,
        cut,
        now,
        false,
        &source_scope::DaemonScopeSync,
    )
    .await?;
    let request = json!({"cutId":cut,"refs":refs});
    let reply = value(EmptyReply::new());
    let aborted = store
        .abort_agent_move(agent, cut, &refs, &request, &reply, now, confirmed.as_ref())
        .map_err(unavailable)?;
    if aborted {
        private_files::cancel(store, cut, agent);
        incoming::clean(store, &root);
    }
    Ok(aborted.then(|| "cancelled".into()))
}

pub async fn handle_with_scope_sync(
    store: Arc<AlfonsoCoreStore>,
    door: &dyn MoveDoor,
    receiver: Option<&dyn MoveReceiver>,
    artifact_root: &Path,
    caller: Option<&subc_protocol::Principal>,
    method: &str,
    params: &Value,
    now: i64,
    scope_sync: &dyn MoveScopeSync,
) -> Result<Value, ErrorBody> {
    if !caller_admitted(caller) {
        return Err(ErrorBody::new(
            RefusalCode::CallerForbidden,
            "agent-data requires reserved:entorhinal",
        ));
    }
    let request = Request::decode(method, params)?;
    match &request {
        Request::Describe(_) => Ok(value(describe())),
        Request::Busy(r) => {
            let registry_takes_parts = registry_takes_parts(receiver).await;
            let mut entries = Vec::new();
            for reference in r.refs.iter() {
                if reference.ref_kind != REF_KIND {
                    return Err(unknown(reference));
                }
                // First, because it doesn't pass by waiting as the others do.
                if store
                    .agent_move_leaves_messages_behind(&reference.r#ref, registry_takes_parts)
                    .map_err(unavailable)?
                {
                    entries.push(
                        BusyEntry::new(BusyState::Busy)
                            .with_reason_code(SEALED_HISTORY)
                            .with_reason(SEALED_HISTORY_TEXT),
                    );
                    continue;
                }
                if let Some(reason) = store
                    .agent_move_unfinished_proposal(&reference.r#ref)
                    .map_err(unavailable)?
                {
                    entries.push(
                        BusyEntry::new(BusyState::Busy)
                            .with_reason_code(HIRE_PROPOSAL_OPEN)
                            .with_reason(reason),
                    );
                    continue;
                }
                let work = store
                    .agent_move_delegated_work(&reference.r#ref)
                    .map_err(unavailable)?;
                entries.push(if work.total > 0 {
                    delegated_work_busy(&work)
                } else if store
                    .agent_move_busy(&reference.r#ref)
                    .map_err(unavailable)?
                {
                    BusyEntry::new(BusyState::Busy)
                        .with_reason_code("send_queued")
                        .with_reason("head work is in flight")
                } else if let Some((session, kind)) = store
                    .agent_move_account_pause(&reference.r#ref)
                    .map_err(unavailable)?
                {
                    if let Some(reason) = store
                        .agent_move_pause_blocker(&reference.r#ref)
                        .map_err(unavailable)?
                    {
                        BusyEntry::new(BusyState::Busy)
                            .with_reason_code(reason)
                            .with_reason("head work is in flight")
                    } else {
                        let mut entry = BusyEntry::new(BusyState::Busy)
                            .with_reason_code("account_limit_pause")
                            .with_reason(
                                "This Fonso's turn is waiting for its plan's usage limit to reset.",
                            );
                        let mut detail = json!({"ref": session});
                        if let Some(kind) = kind {
                            detail["ref_kind"] = json!(kind);
                        }
                        entry.detail = Some(detail);
                        entry
                    }
                } else {
                    BusyEntry::new(BusyState::Idle)
                });
            }
            Ok(value(BusyReply::new(entries)))
        }
        Request::Status(r) => {
            let cut = r.cut_id.as_str();
            store.touch_agent_move(cut, now).map_err(unavailable)?;
            let state = store.agent_move_cut(cut).map_err(unavailable)?;
            let mut step = step_of(state.as_ref());
            if step == Step::Exported
                && store
                    .unconfirmed_move_scope_removal(cut)
                    .map_err(unavailable)?
                    .is_some()
            {
                step = Step::Prepared;
            }
            Ok(value(StatusReply::new(step)))
        }
        Request::Diverged(r) => {
            let cut = r.cut_id.as_str();
            store.touch_agent_move(cut, now).map_err(unavailable)?;
            let mut entries = Vec::new();
            for reference in r.refs.iter() {
                let entry = if reference.ref_kind != REF_KIND {
                    DivergedEntry::new(DivergedState::Unknown)
                } else {
                    match store
                        .agent_move_advanced(&reference.r#ref, cut)
                        .map_err(unavailable)?
                    {
                        Some(advanced) => DivergedEntry::with_reason(
                            DivergedState::Advanced,
                            advanced_reason(advanced),
                        )
                        .map_err(unavailable)?,
                        None => DivergedEntry::new(DivergedState::AtCut),
                    }
                };
                entries.push(entry);
            }
            Ok(value(DivergedReply::new(entries)))
        }
        _ => {
            change(
                store,
                door,
                receiver,
                artifact_root,
                request,
                now,
                scope_sync,
                source_prepare::WRITE_PRIVATE_FILES,
            )
            .await
        }
    }
}

/// Exercise the negotiated writer before it is enabled in the public release.
#[cfg(feature = "test-support")]
pub async fn prepare_with_private_files_for_test(
    store: Arc<AlfonsoCoreStore>,
    door: &dyn MoveDoor,
    root: &Path,
    params: &Value,
    now: i64,
    scope_sync: &dyn MoveScopeSync,
) -> Result<Value, ErrorBody> {
    let request = Request::decode("agent_data.prepare", params)?;
    change(store, door, None, root, request, now, scope_sync, true).await
}

/// Entorhinal publishes `formats` in its hub record so a computer can tell
/// which move streams another computer's prefrontal writes and reads.
/// `import` checks the stream header so archives and pending moves from older
/// builds are still read using the format they were written in.
fn describe() -> DescribeReply {
    DescribeReply::new(
        vec![REF_KIND.into()],
        vec![Store::new(STORE, sync_class::AGENT)],
        false,
    )
    .with_archive(true)
    .with_formats(Formats::new(
        BTreeMap::from([(
            REF_KIND.into(),
            prefrontal_core_store::agent_move::WRITE_FORMAT.into(),
        )]),
        prefrontal_core_store::agent_move::READ_FORMATS
            .map(str::to_owned)
            .to_vec(),
    ))
    .with_features(vec![PREPARE_RECEIVER_READS.into()])
    .expect("a defined agent-data feature")
}

pub fn caller_admitted(caller: Option<&subc_protocol::Principal>) -> bool {
    matches!(caller, Some(subc_protocol::Principal::Reserved { module_id }) if module_id == "entorhinal")
}

pub fn sweep(store: &AlfonsoCoreStore, root: &Path, now: i64) {
    sweep_after_sync(store, root, now, &[]);
}

fn sweep_after_sync(
    store: &AlfonsoCoreStore,
    root: &Path,
    now: i64,
    confirmed: &[(String, MoveScopeStamp)],
) {
    match store.sweep_abandoned_agent_moves_after_sync(now, confirmed) {
        Ok(lifted) => {
            for (cut, agent) in lifted {
                tracing::info!(%cut, %agent, "lifted abandoned agent move freeze");
            }
        }
        Err(err) => tracing::warn!(%err, "agent move abandonment sweep will retry"),
    }
    incoming::clean(store, root);
}

pub async fn sweep_on_timer(
    store: Arc<AlfonsoCoreStore>,
    closed: impl std::future::Future<Output = ()>,
) {
    let mut sweeps = tokio::time::interval(std::time::Duration::from_secs(60));
    sweeps.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    tokio::pin!(closed);
    let root = prefrontal_base::artifacts_v2::artifact_store_location();
    private_files::recover(&store, &root, prefrontal_base::clock::now_ms(), true).await;
    loop {
        tokio::select! {
            _ = &mut closed => break,
            _ = sweeps.tick() => {
                let now = prefrontal_base::clock::now_ms();
                private_files::recover(&store, &root, now, false).await;
                let mut confirmed = Vec::new();
                match store.abandoned_move_scope_restores(now) {
                    Ok(candidates) => for (cut, agent) in candidates {
                        if let Ok(Some(stamp)) = source_scope::restore(&store, &agent, &cut, now, true, &source_scope::DaemonScopeSync).await {
                            confirmed.push((cut, stamp));
                        }
                    },
                    Err(error) => tracing::warn!(%error, "agent move scope restoration sweep will retry"),
                }
                let store = Arc::clone(&store);
                let _ = tokio::task::spawn_blocking(move || sweep_after_sync(&store, &prefrontal_base::artifacts_v2::artifact_store_location(), now, &confirmed)).await;
            }
        }
    }
}

async fn change(
    store: Arc<AlfonsoCoreStore>,
    door: &dyn MoveDoor,
    receiver: Option<&dyn MoveReceiver>,
    root: &Path,
    request: Request,
    now: i64,
    scope_sync: &dyn MoveScopeSync,
    private_writer: bool,
) -> Result<Value, ErrorBody> {
    let op = request.op();
    let cut = request.cut_id().expect("a state change has a cut").as_str();
    let _cut = match op {
        Op::Prepare => Some(source_prepare::lock_prepare(root, cut).await),
        Op::Import | Op::Activate | Op::Abort | Op::Release => {
            Some(source_prepare::lock(root, cut).await)
        }
        _ => None,
    };
    let refs = request.refs().expect("a state change has refs");
    // Idempotency compares the whole request, `sourceCutId` included.
    let params = request.with_sorted_refs().params();
    store.touch_agent_move(cut, now).map_err(unavailable)?;
    if let Some(reply) = replay(&store, cut, op.method(), &params)? {
        if op == Op::Export {
            source_scope::remove(&store, cut, scope_sync).await?;
        }
        if matches!(op, Op::Release | Op::Activate | Op::Abort) {
            if let Some(state) = store.agent_move_cut(cut).map_err(unavailable)? {
                private_files::reconcile_one(&store, cut, &state.agent_id, now);
            }
        }
        return Ok(reply);
    }
    let state = store.agent_move_cut(cut).map_err(unavailable)?;
    let step = step_of(state.as_ref());
    if op == Op::Release && step == Step::Released {
        // Another release may have committed between the reply lookup and the state read.
        if let Some(reply) = replay(&store, cut, op.method(), &params)? {
            return Ok(reply);
        }
    }
    step::advance(op, step).map_err(|err| match err {
        StepRefusal::CutUnknown => ErrorBody::new(
            RefusalCode::CutUnknown,
            format!("no local state for cut {cut}"),
        ),
        StepRefusal::InvalidState { step } => invalid_state(InvalidStateDetail::new(step)),
    })?;
    let started = state
        .as_ref()
        .map(|state| serde_json::from_value::<Refs>(state.refs.clone()))
        .transpose()
        .map_err(unavailable)?;
    step::check_ref_set(op, step, started.as_ref(), refs).map_err(invalid_state)?;
    match op {
        Op::Prepare => {
            let agent = source_agent(refs)?;
            let Request::Prepare(prepare_request) = &request else {
                unreachable!()
            };
            let carry_files = source_prepare::write_private_files(private_writer, prepare_request);
            prepare(
                store,
                door,
                receiver,
                root,
                agent,
                cut,
                refs,
                &params,
                now,
                carry_files,
            )
            .await
        }
        Op::Export => {
            source_agent(refs)?;
            let state = state.expect("export requires prepared state");
            let len = state
                .encoded_bytes
                .ok_or_else(|| unavailable("prepared move has no byte count"))?
                as u64;
            if len > stream::MAX_BYTES {
                return Err(ErrorBody::new(
                    RefusalCode::ParticipantFailed,
                    format!(
                        "move stream exceeds the {} byte (256 MiB) cap: counted {len} bytes",
                        stream::MAX_BYTES
                    ),
                ));
            }
            let session = session_ref(&state.agent_id, cut);
            let reply = value(ExportReply::new(vec![ExportedItem::new(session, len)]));
            if !store
                .finish_move_export(
                    cut,
                    &params,
                    &reply,
                    &prefrontal_base::scope_owner::own_module_id(),
                    now,
                )
                .map_err(unavailable)?
            {
                return Err(invalid_state(InvalidStateDetail::new(Step::Aborted)));
            }
            source_scope::remove(&store, cut, scope_sync).await?;
            Ok(reply)
        }
        Op::Abort => {
            let agent = state
                .as_ref()
                .map(|state| state.agent_id.as_str())
                .or_else(|| {
                    refs.iter()
                        .find(|r| r.ref_kind == REF_KIND)
                        .map(|r| r.r#ref.as_str())
                })
                .unwrap_or("");
            let reply = value(EmptyReply::new());
            let confirmed =
                source_scope::restore(&store, agent, cut, now, false, scope_sync).await?;
            if !store
                .abort_agent_move(
                    agent,
                    cut,
                    &value(refs),
                    &params,
                    &reply,
                    now,
                    confirmed.as_ref(),
                )
                .map_err(unavailable)?
            {
                return Err(invalid_state(InvalidStateDetail::new(step)));
            }
            incoming::clean(&store, root);
            private_files::cancel(&store, cut, agent);
            Ok(reply)
        }
        Op::Release => {
            let Request::Release(release) = &request else {
                unreachable!()
            };
            use prefrontal_core_store::agent_move::MoveReleaseTarget;
            let target = match &release.target {
                ReleaseTarget::Holder { holder_box, .. } => {
                    MoveReleaseTarget::Holder(holder_box.as_deref())
                }
                ReleaseTarget::Archive { archive } => MoveReleaseTarget::Archive(archive.as_str()),
                _ => {
                    return Err(ErrorBody::new(
                        RefusalCode::InvalidRequest,
                        "This computer can release an agent only to another computer or to an archive file.",
                    ))
                }
            };
            let reply = value(ReleaseReply::new(true));
            source_scope::remove(&store, cut, scope_sync).await?;
            match store
                .release_agent_move(cut, target, &params, &reply, now)
                .map_err(unavailable)?
            {
                MoveRelease::Committed(removed) => {
                    tracing::info!(%cut, kept_changed=removed.kept_changed, kept_for_child=removed.kept_for_child, "released agent move");
                    incoming::clean(&store, root);
                    left_files::tell_moved(
                        &store,
                        source_agent(refs)?,
                        cut,
                        now,
                        Some(matches!(release.target, ReleaseTarget::Archive { .. })),
                    );
                    Ok(reply)
                }
                MoveRelease::AlreadyReleased => replay(&store, cut, op.method(), &params)?
                    .ok_or_else(|| unavailable("released move has no reply")),
                MoveRelease::CutChanged => Err(invalid_state(InvalidStateDetail::new(step_of(
                    store.agent_move_cut(cut).map_err(unavailable)?.as_ref(),
                )))),
            }
        }
        Op::Import | Op::Activate => {
            let agent = match refs.as_slice() {
                [r] if r.ref_kind == REF_KIND => &r.r#ref,
                _ => {
                    return Err(ErrorBody::new(
                        RefusalCode::InvalidRequest,
                        "expected one agent ref",
                    ))
                }
            };
            let receiver =
                receiver.ok_or_else(|| unavailable("the move receiver is not available"))?;
            let context = incoming::ReceiverOp {
                store: &store,
                door,
                receiver,
                artifact_root: root,
                agent,
                cut,
                source_cut: source_cut(&request).map(CutId::as_str),
                refs,
                request: &params,
                now,
            };
            let result = if op == Op::Import {
                context.import().await
            } else {
                context.activate().await
            };
            if let Err(err) = &result {
                if matches!(
                    err.code,
                    RefusalCode::ParticipantFailed
                        | RefusalCode::LocalAdvanced
                        | RefusalCode::IncompatibleVersion
                        | RefusalCode::DigestMismatch
                ) {
                    let reply = serde_json::json!({"refusal":err});
                    if op == Op::Import {
                        store
                            .record_move_import_refusal(
                                agent,
                                cut,
                                &value(refs),
                                &params,
                                &reply,
                                now,
                            )
                            .map_err(unavailable)?;
                    } else {
                        store
                            .record_move_activate_refusal(cut, &params, &reply)
                            .map_err(unavailable)?;
                    }
                    if let Some(reply) = replay(&store, cut, op.method(), &params)? {
                        return Ok(reply);
                    }
                }
            }
            result
        }
        _ => Err(unavailable("this agent-data operation is not available")),
    }
}

fn replay(
    store: &AlfonsoCoreStore,
    cut: &str,
    op: &str,
    params: &Value,
) -> Result<Option<Value>, ErrorBody> {
    let Some((first, reply)) = store.agent_move_reply(cut, op).map_err(unavailable)? else {
        return Ok(None);
    };
    if &first != params {
        return Err(reused());
    }
    if let Some(error) = reply.get("refusal") {
        return Err(serde_json::from_value(error.clone()).map_err(unavailable)?);
    }
    Ok(Some(reply))
}

fn source_agent(refs: &Refs) -> Result<&str, ErrorBody> {
    let mut refs = refs.iter();
    let Some(first) = refs.next() else {
        return Err(ErrorBody::new(
            RefusalCode::InvalidRequest,
            "expected an agent data ref",
        ));
    };
    if first.ref_kind != REF_KIND {
        return Err(unknown(first));
    }
    if let Some(extra) = refs.next() {
        return Err(unknown(extra));
    }
    Ok(&first.r#ref)
}

async fn registry_takes_parts(receiver: Option<&dyn MoveReceiver>) -> bool {
    match receiver {
        Some(receiver) => receiver.registry_takes_sealed_parts().await,
        None => false,
    }
}

async fn prepare(
    store: Arc<AlfonsoCoreStore>,
    door: &dyn MoveDoor,
    receiver: Option<&dyn MoveReceiver>,
    root: &Path,
    agent: &str,
    cut: &str,
    refs: &Refs,
    params: &Value,
    now: i64,
    carry_files: bool,
) -> Result<Value, ErrorBody> {
    let refs = value(refs);
    // Ask before locking the store, because the daemon can take time to reply.
    let begun = if registry_takes_parts(receiver).await {
        store.begin_agent_move_with_registered_parts(agent, cut, &refs, params, now)
    } else {
        store.begin_agent_move(agent, cut, &refs, params, now)
    };
    let begun = match begun {
        Err(error)
            if error.refusal()
                == Some(prefrontal_core_store::StoreRefusal::ProjectFolderChanging) =>
        {
            PrepareSource::Busy("project_folder_changing")
        }
        outcome => outcome.map_err(unavailable)?,
    };
    let header = match begun {
        PrepareSource::Frozen(header) => header,
        PrepareSource::Busy(reason) => {
            let explanation = if reason == "project_folder_changing" {
                format!("Agent {agent} can't move right now, because the folder of its project is being moved. Try again in a minute.")
            } else {
                format!(
                    "Agent {agent} can't move right now: {reason}. Try again once that finishes."
                )
            };
            return Err(ErrorBody::with_typed_detail(
                Detail::Busy(BusyDetail::new(vec![BusyRef::new(
                    REF_KIND,
                    agent,
                    explanation,
                )
                .with_reason_code(reason)])),
                "agent cannot move now",
            ));
        }
        PrepareSource::NotExportable(reason) => {
            return Err(ErrorBody::new(
                RefusalCode::NotExportable,
                format!("Agent {agent} can't move: {reason}."),
            ))
        }
        PrepareSource::UnfinishedProposal(reason) => {
            return Err(incoming::busy(agent, HIRE_PROPOSAL_OPEN, reason))
        }
        PrepareSource::SealedHistory => {
            // Entorhinal, which drives the move, accepts only a fixed list of
            // refusal codes. This one says that data can't leave this computer,
            // and the detail names the reason.
            let mut refusal = ErrorBody::new(RefusalCode::NotExportable, SEALED_HISTORY_TEXT);
            refusal.detail = Some(json!({"reason_code": SEALED_HISTORY}));
            return Err(refusal);
        }
        PrepareSource::OtherRequest => return Err(reused()),
        PrepareSource::Finished => {
            return Err(invalid_state(InvalidStateDetail::new(step_of(
                store.agent_move_cut(cut).map_err(unavailable)?.as_ref(),
            ))))
        }
    };
    // The local freeze holds inbox delivery while the runner's hold is lifted.
    if let Some(receiver) = receiver {
        receiver.lift_source_session_hold(agent).await?;
    }
    let source = Arc::clone(&store);
    let path = root.to_owned();
    let pinned = header.clone();
    let staged = tokio::task::spawn_blocking(move || {
        source_prepare::checkpoint(source, &path, &pinned, carry_files)
    })
    .await
    .map_err(unavailable)??;
    if let Some(name) = staged.spool_name {
        let file =
            std::fs::File::open(source_prepare::spool_path(root, &name)).map_err(unavailable)?;
        door::upload(door, &session_ref(agent, cut), file, staged.len).await?;
    }
    let reply = store
        .finish_move_prepare(&header, params)
        .map_err(unavailable)?
        .ok_or_else(|| invalid_state(InvalidStateDetail::new(Step::Aborted)))?;
    incoming::clean(&store, root);
    Ok(reply)
}

//! Validate the installed wire's ACK before the SDK can publish any scopes.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::Ordering;

use prefrontal_core_module::core_config::applied::PROJECT_SETTINGS;
use prefrontal_core_module::scope_owner::{
    AcceptedSync, PublicationCoordinator, ON_BEHALF_OF_AGENT_CAPABILITY, WORKER_RUNS_CAPABILITY,
};
use prefrontal_core_store::run_scope::RunScopeLifecycle;
use subc_client_rs::{
    config::CONFIG_GATE_CAPABILITY, ResumeRefused, ResumeScopeSync, ScopeCallError, ScopeSyncReply,
};
use subc_protocol::scope::{
    ScopeKind, ScopeRecord, ScopeRecordOutcome, SCOPE_APPLY_OP, SCOPE_SYNC_OP,
    SCOPE_WORKDIR_CAPABILITY,
};

use super::*;
use crate::{ModuleHelloAckBody, StorageBackend, StorageDescriptor};

const FIXED_CAPABILITIES: &[&str] = &[
    ON_BEHALF_OF_AGENT_CAPABILITY,
    WORKER_RUNS_CAPABILITY,
    prefrontal_core_module::scope_bind_proof::CAP_SCOPE_BIND_PROOF_V2,
    subc_protocol::manifest::CAP_SCOPE_REPLACE_IF_IDLE_V1,
    SCOPE_WORKDIR_CAPABILITY,
    prefrontal_core_module::activity_ledger::CAPABILITY,
    CONFIG_GATE_CAPABILITY,
];

fn validate_replacement(
    initial: &ModuleHelloAckBody,
    project_settings: bool,
    scope_apply_supported: bool,
    replacement: &ModuleHandle,
) -> Result<(), Failure> {
    if let Some(storage) = replacement.storage() {
        let descriptor: StorageDescriptor =
            serde_json::from_value(storage.clone()).map_err(|_| Failure::StorageUnresolvable)?;
        if !matches!(descriptor.backend, StorageBackend::Sqlite { .. }) {
            return Err(Failure::StorageUnresolvable);
        }
    }
    // Also distinguish a missing descriptor (the dev fallback) from one
    // explicitly offered by the daemon, even if their paths happen to match.
    if initial.storage.as_ref() != replacement.storage() {
        return Err(Failure::StorageChanged);
    }
    if initial.machine_id.as_deref() != replacement.machine_id().map(|id| id.as_str()) {
        return Err(Failure::MachineChanged);
    }
    for &capability in FIXED_CAPABILITIES {
        let supported_at_boot = initial
            .subc_capabilities
            .iter()
            .any(|cap| cap == capability);
        if supported_at_boot != replacement.daemon_supports(capability) {
            return Err(Failure::CapabilityChanged(capability));
        }
    }
    // Boot may have enabled projects through server.describe; do not call it
    // here. Only the replacement's HELLO_ACK can validate that decision.
    if project_settings != replacement.daemon_supports(PROJECT_SETTINGS) {
        return Err(Failure::CapabilityChanged(PROJECT_SETTINGS));
    }
    let offers = |op: &str| replacement.daemon_ops().iter().any(|offered| offered == op);
    if !offers(SCOPE_SYNC_OP) {
        return Err(Failure::MissingScopeSync);
    }
    if offers(SCOPE_APPLY_OP) != scope_apply_supported {
        return Err(Failure::ScopeApplyChanged);
    }
    Ok(())
}

impl CoreHandler {
    pub(crate) fn record_startup_ack(&self, ack: &ModuleHelloAckBody) {
        let _ = self.inner.live_upgrade.while_running(|| {
            if self.inner.startup_ack.get().is_some() {
                // Replacement ACKs must not overwrite the boot baseline.
                return;
            }
            self.inner.activity_supported.store(
                ack.subc_capabilities.iter().any(|capability| {
                    capability == prefrontal_core_module::activity_ledger::CAPABILITY
                }),
                Ordering::Release,
            );
            self.inner.scope_apply_supported.store(
                ack.subc_ops.iter().any(|op| op == SCOPE_APPLY_OP),
                Ordering::Release,
            );
            let _ = self.inner.startup_ack.set(ModuleHelloAckBody {
                negotiated_ver: ack.negotiated_ver,
                subc_ops: ack.subc_ops.clone(),
                subc_capabilities: ack.subc_capabilities.clone(),
                storage: ack.storage.clone(),
                machine_id: ack.machine_id.clone(),
                resume_token: None,
            });
        });
    }

    pub(crate) fn check_replacement(&self, handle: &ModuleHandle) -> Result<(), ResumeRefused> {
        let lifecycle = &self.inner.live_upgrade;
        let mut state = lifecycle.lock();
        lifecycle.check_gap_deadline(&mut state);
        if state.decision.is_some() {
            return Err(ResumeRefused {
                reason: "prefrontal had already decided to shut down, so it restarts instead of resuming".into(),
            });
        }
        let checked = (|| {
            let gap = state.gap.as_ref().ok_or(Failure::ResumeUnavailable)?;
            let core = self.state().ok_or(Failure::ResumeUnavailable)?;
            let initial = self
                .inner
                .startup_ack
                .get()
                .ok_or(Failure::ResumeUnavailable)?;
            validate_replacement(
                initial,
                core.manager.core_config_files().projects_enabled(),
                self.inner.scope_apply_supported.load(Ordering::Acquire),
                handle,
            )?;
            let retiring = gap.target - 1;
            lifecycle.cut(&mut state, retiring);
            Ok(())
        })();
        checked.map_err(|failure| {
            // Preserve the process exit report and fail held work even though
            // the SDK closes the replacement wire itself on refusal.
            lifecycle.decide(&mut state, Decision::Failure(failure));
            ResumeRefused {
                reason: format!("prefrontal restarts instead of resuming: {failure}"),
            }
        })
    }

    pub(crate) async fn make_resume_scope_sync(
        &self,
        handle: &ModuleHandle,
    ) -> Option<ResumeScopeSync> {
        let request = self.snapshot_for_resume(handle).await;
        if self.inner.live_upgrade.decision().is_some() {
            // None would let the SDK start its new config session. Keep the
            // replacement fenced until run drops serving on the exit decision.
            return std::future::pending().await;
        }
        request
    }

    async fn snapshot_for_resume(&self, handle: &ModuleHandle) -> Option<ResumeScopeSync> {
        let lifecycle = &self.inner.live_upgrade;
        let Some(core) = self.state() else {
            lifecycle.fail(Failure::ResumeUnavailable);
            return None;
        };
        let (owner, target) = {
            let mut state = lifecycle.lock();
            lifecycle.check_gap_deadline(&mut state);
            if state.decision.is_some() {
                return None;
            }
            let prepare = (|| {
                let gap = state
                    .gap
                    .as_ref()
                    .filter(|gap| matches!(gap.phase, Phase::Cut))
                    .ok_or(Failure::ResumeUnavailable)?;
                let owner = state.owner.clone().ok_or(Failure::NoScopeOwner)?;
                Ok((owner, gap.target))
            })();
            match prepare {
                Ok(prepared) => prepared,
                Err(failure) => {
                    lifecycle.decide(&mut state, Decision::Failure(failure));
                    return None;
                }
            }
        };
        let replacement = super::reopen::Replacement::capture(target, handle);
        lifecycle.drain_work(target - 1).await;
        let coordinator = owner.coordinator();
        let _publication = coordinator.lock().await;
        let mut state = lifecycle.lock();
        lifecycle.check_gap_deadline(&mut state);
        if state.decision.is_some() {
            return None;
        }
        if !state
            .gap
            .as_ref()
            .is_some_and(|gap| gap.target == target && matches!(gap.phase, Phase::Cut))
        {
            lifecycle.decide(&mut state, Decision::Failure(Failure::ResumeUnavailable));
            return None;
        }
        let snapshot = (|| {
            let mut scopes = owner.resume_scope_records().ok_or(Failure::NoResumeImage)?;
            let now = crate::now_ms() as i64;
            filter_locally_ended(
                &core.store,
                &coordinator,
                &self.inner.module_id,
                &mut scopes,
                now,
            )?;
            Ok(ResumeScopeSync {
                generation: owner.next_generation(now),
                scopes,
            })
        })();
        lifecycle.check_gap_deadline(&mut state);
        if state.decision.is_some() {
            return None;
        }
        match snapshot {
            Ok(frame) => {
                state.replacement = Some(replacement);
                state.gap.as_mut().expect("checked reconnect gap").phase =
                    Phase::HookSent(frame.clone());
                Some(frame)
            }
            Err(failure) => {
                lifecycle.decide(&mut state, Decision::Failure(failure));
                None
            }
        }
    }

    pub(crate) fn finish_resume_scope_sync(
        &self,
        outcome: Option<Result<ScopeSyncReply, ScopeCallError>>,
    ) {
        self.inner.live_upgrade.accept_hook(outcome.map(|reply| {
            reply.map(|reply| AcceptedSync {
                generation: reply.generation,
                results: reply.results,
                ended: reply.ended,
            })
        }));
        self.inner.live_upgrade.reconnected.notify_one();
    }
}

impl Lifecycle {
    fn accept_hook(&self, outcome: Option<Result<AcceptedSync, ScopeCallError>>) {
        let mut state = self.lock();
        self.check_gap_deadline(&mut state);
        if state.decision.is_some() {
            return;
        }
        let accepted = (|| {
            let State { gap, owner, .. } = &mut *state;
            let gap = gap.as_mut().ok_or(Failure::ResumeUnavailable)?;
            let Phase::HookSent(frame) = std::mem::replace(&mut gap.phase, Phase::Cut) else {
                return Err(Failure::NoHookReply);
            };
            let accepted = outcome
                .ok_or(Failure::NoHookReply)?
                .map_err(|_| Failure::HookCallFailed)?;
            if !hook_accepted(&frame, &accepted) {
                return Err(Failure::HookNotAccepted);
            }
            let owner = owner.as_ref().ok_or(Failure::NoScopeOwner)?;
            owner
                .seed_reconnected_scope_sync(gap.target, frame.scopes, accepted)
                .map_err(|_| Failure::HookSeedFailed)?;
            gap.phase = Phase::ScopeAccepted;
            Ok(())
        })();
        match accepted {
            Ok(()) => self.make_ready(&mut state),
            Err(failure) => {
                self.decide(&mut state, Decision::Failure(failure));
            }
        }
    }
}

fn hook_accepted(frame: &ResumeScopeSync, reply: &AcceptedSync) -> bool {
    if reply.generation != frame.generation {
        return false;
    }
    let expected: HashMap<_, _> = frame
        .scopes
        .iter()
        .map(|scope| (scope.scope_ref.as_str(), scope.scope_epoch))
        .collect();
    let mut applied = HashSet::with_capacity(expected.len());
    for result in &reply.results {
        if result.outcome == ScopeRecordOutcome::Refused {
            return false;
        }
        if let Some(&epoch) = expected.get(result.scope_ref.as_str()) {
            if epoch != result.scope_epoch {
                return false;
            }
            applied.insert(result.scope_ref.as_str());
        }
    }
    applied.len() == expected.len()
        && !reply
            .ended
            .iter()
            .any(|end| expected.contains_key(end.scope_ref.as_str()))
}

fn filter_locally_ended(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    coordinator: &PublicationCoordinator,
    module_id: &str,
    scopes: &mut Vec<ScopeRecord>,
    now: i64,
) -> Result<(), Failure> {
    // The last accepted epoch and decoration stay intact. The local sources
    // only decide whether that reference is still live; the repair sync will
    // publish epoch changes and references that opened during the gap.
    let mut ended = HashSet::new();
    for scope in scopes.iter() {
        let reference = &scope.scope_ref;
        let expired = scope
            .expires_at_ms
            .is_some_and(|end| end <= now.max(0) as u64);
        let live = if expired {
            false
        } else if let Some(run_id) = reference.strip_prefix("run:") {
            store
                .owned_run_scope(run_id)
                .map_err(|_| Failure::SnapshotFailed)?
                .is_some_and(|run| run.lifecycle == RunScopeLifecycle::Running)
        } else if prefrontal_base::flow_read_scope::is_flow_read_ref(reference) {
            coordinator
                .flow_reads
                .lock()
                .expect("flow reads poisoned")
                .contains_key(reference)
        } else if scope.attributes.flow_id.is_some() {
            // Old images may still have flow scopes; a reconnect must not
            // restore records whose authority now belongs to Basal.
            false
        } else if scope.kind == ScopeKind::Ephemeral {
            coordinator
                .routing_operations
                .lock()
                .expect("routing operations poisoned")
                .contains_key(reference)
        } else {
            store
                .session_scope_for_ref(reference)
                .map_err(|_| Failure::SnapshotFailed)?
                .is_some_and(|row| row.removed_at.is_none())
        };
        if !live {
            ended.insert(reference.clone());
        }
    }
    // An old parent link cannot be published once the parent has ended.
    loop {
        let before = ended.len();
        for scope in scopes.iter() {
            if scope.parent.as_ref().is_some_and(|parent| {
                matches!(&parent.owner, subc_protocol::Principal::Reserved { module_id: owner } if owner == module_id)
                    && ended.contains(&parent.scope_ref)
            }) {
                ended.insert(scope.scope_ref.clone());
            }
        }
        if ended.len() == before {
            break;
        }
    }
    scopes.retain(|scope| !ended.contains(&scope.scope_ref));
    Ok(())
}

#[cfg(test)]
#[path = "../runtime_tests/live_upgrade/hook_validation.rs"]
mod tests;

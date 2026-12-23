//! The upgrade deadline and terminal decision belong to the process, not the SDK wire.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use prefrontal_core_module::lock_recovery::{LockRecovery, LockRecoveryError};
use prefrontal_core_module::scope_owner::{ScopeOwner, UnscopedReason};
use subc_client_rs::{ConnectionEnd, ModuleHandle, ResumeScopeSync};
use tokio::sync::Notify;
use tokio::time::Instant;

use crate::{CoreHandler, ModuleError};

pub(super) mod health;
mod hook;
mod readiness;
mod reopen;
pub(crate) mod routes;
mod run;
mod settings;
pub(super) use run::serve_process;

#[cfg(test)]
#[path = "../runtime_tests/live_upgrade/failure.rs"]
mod tests;

#[cfg(test)]
#[path = "../runtime_tests/live_upgrade/health.rs"]
mod health_tests;

#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
#[path = "../runtime_tests/live_upgrade/supervised.rs"]
mod supervised_tests;

type Owner = ScopeOwner<ModuleHandle>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Failure {
    StartupUncommitted,
    NoConfigGate,
    NoScopeOwner,
    Unscoped(UnscopedReason),
    GenerationUnready,
    GenerationExhausted,
    Deadline,
    ConnectionEnded(ConnectionEnd),
    RepairUnscoped(UnscopedReason),
    ResumeUnavailable,
    StorageUnresolvable,
    StorageChanged,
    MachineChanged,
    CapabilityChanged(&'static str),
    MissingScopeSync,
    ScopeApplyChanged,
    NoResumeImage,
    SnapshotFailed,
    NoHookReply,
    HookCallFailed,
    HookNotAccepted,
    HookSeedFailed,
    SettingsApplyFailed,
    SettingsRefused(&'static str),
}

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::StartupUncommitted => f.write_str("startup had not committed"),
            Self::NoConfigGate => f.write_str("the initial daemon did not offer config.gate"),
            Self::NoScopeOwner => f.write_str("no scope owner was started"),
            Self::Unscoped(reason) => write!(f, "the scope owner is unscoped ({reason:?})"),
            Self::GenerationUnready => f.write_str("another notice arrived before readiness"),
            Self::GenerationExhausted => f.write_str("connection generation counter exhausted"),
            Self::Deadline => f.write_str("the reconnect deadline expired before readiness"),
            Self::ConnectionEnded(end) => write!(f, "the connection ended ({})", end.as_str()),
            Self::RepairUnscoped(reason) => write!(f, "scope repair went unscoped ({reason:?})"),
            Self::ResumeUnavailable => {
                f.write_str("the SDK resumed without an eligible upgrade notice")
            }
            Self::StorageUnresolvable => {
                f.write_str("the replacement storage descriptor could not be resolved")
            }
            Self::StorageChanged => f.write_str("the replacement storage descriptor changed"),
            Self::MachineChanged => f.write_str("the replacement machine identity changed"),
            Self::CapabilityChanged(capability) => {
                write!(f, "the replacement offering for {capability} changed")
            }
            Self::MissingScopeSync => {
                f.write_str("the replacement daemon does not offer scope.sync")
            }
            Self::ScopeApplyChanged => {
                f.write_str("the replacement daemon changed whether it offers scope.apply")
            }
            Self::NoResumeImage => f.write_str("no accepted scope image is available"),
            Self::SnapshotFailed => f.write_str("the local scope snapshot could not be filtered"),
            Self::NoHookReply => f.write_str("the first scope sync had no reply"),
            Self::HookCallFailed => f.write_str("the first scope sync call failed"),
            Self::HookNotAccepted => {
                f.write_str("the first scope sync did not accept the entire scope image")
            }
            Self::HookSeedFailed => f.write_str("the accepted scope image could not be installed"),
            Self::SettingsApplyFailed => {
                f.write_str("the replacement's user settings could not be applied")
            }
            Self::SettingsRefused(code) => {
                write!(f, "the replacement refused user settings ({code})")
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Decision {
    Failure(Failure),
    LockRecovery(LockRecoveryError),
    DaemonGoodbye,
}

impl Decision {
    pub(super) fn into_error(self) -> ModuleError {
        ModuleError::Message(match self {
            Self::Failure(failure) => format!("daemon live upgrade failed: {failure}"),
            Self::LockRecovery(error) => error.to_string(),
            Self::DaemonGoodbye => "the daemon connection ended".into(),
        })
    }

    fn into_outcome(self) -> Result<(), ModuleError> {
        match self {
            Self::DaemonGoodbye => Ok(()),
            other => Err(other.into_error()),
        }
    }
}

enum Phase {
    Announced,
    Cut,
    HookSent(ResumeScopeSync),
    ScopeAccepted,
}

struct Gap {
    target: u64,
    deadline: Instant,
    phase: Phase,
    user_settings_applied: bool,
}

#[derive(Default)]
struct State {
    // Generation zero is the original connection. A notice allocates the next
    // generation before the old wire is closed.
    generation: u64,
    gap: Option<Gap>,
    decision: Option<Decision>,
    owner: Option<Arc<Owner>>,
    handle: Option<ModuleHandle>,
    handler: std::sync::Weak<crate::CoreHandlerInner>,
    replacement: Option<reopen::Replacement>,
}

#[derive(Default)]
pub(super) struct Lifecycle {
    state: Mutex<State>,
    // The health probe must not wait on the lifecycle lock while it is advancing a gap.
    reconnecting: AtomicBool,
    work: Mutex<Option<reopen::GenerationWork>>,
    import_done: Arc<std::sync::atomic::AtomicBool>,
    location_position: prefrontal_base::entorhinal_residence::WatchPosition,
    primary: std::sync::OnceLock<prefrontal_base::subscription_hub::connection::Registration>,
    // Signalled when a resumed connection serves; `declare_ready` waits on it.
    pub(super) reconnected: Arc<Notify>,
    // The boot and serving selects take turns waiting on this notification.
    changed: Notify,
    // Set once the process coordinator (`run::drive`) serves this lifecycle. Only
    // then is anyone waiting to turn a daemon GOODBYE into the process exit; an
    // in-process harness that serves the handler directly is not.
    driven: AtomicBool,
}

impl Lifecycle {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().expect("live upgrade lifecycle poisoned")
    }

    /// Record that the process coordinator now serves this lifecycle.
    pub(super) fn mark_driven(&self) {
        self.driven
            .store(true, std::sync::atomic::Ordering::Release);
    }

    pub(super) fn decision(&self) -> Option<Decision> {
        self.lock().decision.clone()
    }

    /// Run a synchronous effect while holding the decision lock, unless a terminal
    /// decision has already been made. A decision taken meanwhile waits for it.
    pub(super) fn while_running<T>(&self, effect: impl FnOnce() -> T) -> Result<T, Decision> {
        let state = self.lock();
        match &state.decision {
            Some(decision) => Err(decision.clone()),
            None => Ok(effect()),
        }
    }

    fn decide(&self, state: &mut State, decision: Decision) -> Decision {
        if let Some(winner) = &state.decision {
            return winner.clone();
        }
        state.decision = Some(decision.clone());
        if let Some(owner) = &state.owner {
            owner.fail_scope_reconnect();
        }
        self.changed.notify_one();
        decision
    }

    fn fail(&self, failure: Failure) {
        self.decide(&mut self.lock(), Decision::Failure(failure));
    }

    fn repair_failed(&self, connection: u64, reason: UnscopedReason) {
        let mut state = self.lock();
        if state.generation == connection {
            self.decide(
                &mut state,
                Decision::Failure(Failure::RepairUnscoped(reason)),
            );
        }
    }

    fn notice(
        &self,
        deadline: Instant,
        eligibility: impl FnOnce(Option<&Owner>) -> Result<(), Failure>,
    ) -> Option<u64> {
        let mut state = self.lock();
        if state.decision.is_some() {
            return None;
        }
        let opened = (|| {
            if state.gap.is_some() {
                return Err(Failure::GenerationUnready);
            }
            eligibility(state.owner.as_deref())?;
            let target = state
                .generation
                .checked_add(1)
                .ok_or(Failure::GenerationExhausted)?;
            if deadline <= Instant::now() {
                return Err(Failure::Deadline);
            }
            Ok(Gap {
                target,
                deadline,
                phase: Phase::Announced,
                user_settings_applied: false,
            })
        })();
        match opened {
            Ok(gap) => {
                if let Some(owner) = &state.owner {
                    owner.retain_scope_owner_for_upgrade();
                    owner.announce_scope_reconnect(gap.target);
                }
                let retiring = state.generation;
                state.generation = gap.target;
                state.gap = Some(gap);
                self.reconnecting.store(true, Ordering::Release);
                self.changed.notify_one();
                Some(retiring)
            }
            Err(failure) => {
                self.decide(&mut state, Decision::Failure(failure));
                None
            }
        }
    }

    fn cut(&self, state: &mut State, retiring: u64) -> bool {
        let Some(gap) = state.gap.as_mut() else {
            return false;
        };
        if state.decision.is_some()
            || retiring.checked_add(1) != Some(gap.target)
            || !matches!(gap.phase, Phase::Announced)
        {
            return false;
        }
        if let Some(owner) = &state.owner {
            owner.begin_scope_reconnect(gap.target);
        }
        if let Some(handler) = state.handler.upgrade() {
            handler.retire_routes(retiring, gap.target);
        }
        self.retire_work(retiring);
        gap.phase = Phase::Cut;
        true
    }

    fn check_gap_deadline(&self, state: &mut State) {
        if state
            .gap
            .as_ref()
            .is_some_and(|gap| Instant::now() >= gap.deadline)
        {
            self.decide(state, Decision::Failure(Failure::Deadline));
        }
    }

    fn make_ready(&self, state: &mut State) {
        self.check_gap_deadline(state);
        if state.decision.is_some() {
            return;
        }
        if let Some(gap) = &state.gap {
            if gap.user_settings_applied && matches!(gap.phase, Phase::ScopeAccepted) {
                if let Some(owner) = &state.owner {
                    owner.mark_scope_reconnect_ready(gap.target);
                }
                state.gap = None;
                self.reconnecting.store(false, Ordering::Release);
                self.reopen(state);
                self.changed.notify_one();
            }
        }
    }

    async fn wait_for_exit(&self, recovery: &LockRecovery) -> Decision {
        loop {
            let gap = {
                let state = self.lock();
                if let Some(decision) = &state.decision {
                    return decision.clone();
                }
                state.gap.as_ref().map(|gap| (gap.target, gap.deadline))
            };
            tokio::select! {
                biased;
                () = async {
                    match gap {
                        Some((_, deadline)) => tokio::time::sleep_until(deadline).await,
                        None => std::future::pending().await,
                    }
                } => {
                    let mut state = self.lock();
                    if state.gap.as_ref().map(|open| open.target) == gap.map(|(target, _)| target) {
                        return self.decide(&mut state, Decision::Failure(Failure::Deadline));
                    }
                }
                error = recovery.shutdown_requested() => {
                    return self.decide(&mut self.lock(), Decision::LockRecovery(error));
                }
                () = self.changed.notified() => {}
            }
        }
    }

    pub(super) async fn connection_end(&self, end: ConnectionEnd) {
        let must_exit = {
            let mut state = self.lock();
            if state.decision.is_some() {
                true
            } else if state.gap.is_some() {
                // This process never cancels the SDK's stop handle, so even a
                // local Closed end during the gap is an unexpected disconnect.
                self.decide(&mut state, Decision::Failure(Failure::ConnectionEnded(end)));
                true
            } else if end == ConnectionEnd::Goodbye
                && self.driven.load(std::sync::atomic::Ordering::Acquire)
            {
                self.decide(&mut state, Decision::DaemonGoodbye);
                true
            } else {
                false
            }
        };
        if must_exit {
            // Returning from this hook can make the SDK exit the process.
            // Yield to `drive` instead: its terminal branch drops serving and
            // lets the main thread shut down the runtime and report the exit.
            std::future::pending::<()>().await;
        }
    }
}

impl CoreHandler {
    pub(super) fn on_upgrade_notice(&self, deadline: Instant) {
        let retiring = self.inner.live_upgrade.notice(deadline, |owner| {
            if self.inner.state.get().is_none() {
                return Err(Failure::StartupUncommitted);
            }
            let gate = subc_client_rs::config::CONFIG_GATE_CAPABILITY;
            if !self.inner.startup_ack.get().is_some_and(|ack| {
                ack.subc_capabilities
                    .iter()
                    .any(|capability| capability == gate)
            }) {
                return Err(Failure::NoConfigGate);
            }
            let owner = owner.ok_or(Failure::NoScopeOwner)?;
            if let Some(reason) = owner.unscoped_reason() {
                return Err(Failure::Unscoped(reason));
            }
            Ok(())
        });
        if let Some(retiring) = retiring {
            // Capture closed() before the SDK installs the replacement. The
            // future is bound to this wire even though the handle is reused.
            let closed = self
                .inner
                .live_upgrade
                .lock()
                .handle
                .as_ref()
                .map(ModuleHandle::closed);
            if let Some(closed) = closed {
                let handler = Arc::downgrade(&self.inner);
                tokio::spawn(async move {
                    closed.await;
                    if let Some(handler) = handler.upgrade() {
                        let lifecycle = &handler.live_upgrade;
                        lifecycle.cut(&mut lifecycle.lock(), retiring);
                    }
                });
            }
        }
    }

    pub(super) fn register_upgrade_scope_owner(&self, owner: &Arc<Owner>, handle: &ModuleHandle) {
        let handler = Arc::downgrade(&self.inner);
        owner.set_scope_reconnect_failure_handler(move |connection, reason| {
            if let Some(handler) = handler.upgrade() {
                handler.live_upgrade.repair_failed(connection, reason);
            }
        });
        let mut state = self.inner.live_upgrade.lock();
        if state.decision.is_some() {
            owner.fail_scope_reconnect();
        } else {
            owner.set_upgrade_resend_enabled(run::LIVE_UPGRADE_ENABLED);
            state.owner = Some(Arc::clone(owner));
            state.handle = Some(handle.clone());
            state.handler = Arc::downgrade(&self.inner);
        }
    }
}

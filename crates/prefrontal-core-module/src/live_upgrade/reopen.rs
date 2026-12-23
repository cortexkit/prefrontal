use std::path::PathBuf;
use std::sync::{Arc, Weak};

use prefrontal_base::subscription_hub::connection::{closed, Closed, Registration};
use prefrontal_core_module::{
    activity_ledger, ask_head::AskHeadScopeReader, manager_runtime::ManagerRuntime,
    scope_owner::spawn_sync_loop,
};
use subc_client_rs::ModuleHandle;
use subc_protocol::scope::{ScopeParent, ScopeStamp};
use tokio::task::JoinHandle;

use super::{Lifecycle, Owner, State};
use crate::{CoreHandler, CoreState};

pub(super) struct Replacement {
    handle: ModuleHandle,
    work: GenerationWork,
}

impl Replacement {
    pub(super) fn capture(generation: u64, handle: &ModuleHandle) -> Self {
        Self {
            handle: handle.clone(),
            work: GenerationWork::new(generation, handle),
        }
    }
}

pub(super) struct GenerationWork {
    generation: u64,
    retire: Option<tokio::sync::oneshot::Sender<()>>,
    closed: Closed,
    jobs: Vec<JoinHandle<()>>,
    activity: Weak<ManagerRuntime>,
}

impl GenerationWork {
    fn new(generation: u64, handle: &ModuleHandle) -> Self {
        let (retire, retiring) = tokio::sync::oneshot::channel();
        let wire_closed = handle.closed();
        Self {
            generation,
            retire: Some(retire),
            closed: closed(async move {
                tokio::select! { _ = wire_closed => {}, _ = retiring => {} }
            }),
            jobs: Vec::new(),
            activity: Weak::new(),
        }
    }

    fn retire(&mut self) {
        drop(self.retire.take());
        if let Some(manager) = std::mem::take(&mut self.activity).upgrade() {
            manager.retire_activity_ledger_connection();
        }
    }
}

impl Drop for GenerationWork {
    fn drop(&mut self) {
        self.retire();
    }
}

impl Lifecycle {
    #[cfg(test)]
    pub(super) fn running_jobs(&self) -> Option<(u64, usize, Closed)> {
        self.work
            .lock()
            .unwrap()
            .as_ref()
            .map(|work| (work.generation, work.jobs.len(), work.closed.clone()))
    }

    pub(super) fn register_primary(&self, path: PathBuf) {
        self.primary.get_or_init(|| Registration::new(path));
    }

    pub(super) fn retire_work(&self, generation: u64) {
        let mut active = self.work.lock().unwrap();
        if let Some(work) = active.as_mut().filter(|work| work.generation == generation) {
            work.retire();
        }
    }

    pub(super) async fn drain_work(&self, generation: u64) {
        let jobs = self
            .work
            .lock()
            .unwrap()
            .as_mut()
            .filter(|work| work.generation == generation)
            .map(|work| std::mem::take(&mut work.jobs))
            .unwrap_or_default();
        // Join before adopting the replacement: even a refresh already being
        // polled when its wire closed must finish before a new refresh starts.
        for job in jobs {
            let _ = job.await;
        }
    }

    pub(super) fn reopen(&self, state: &mut State) {
        let Some(Replacement { handle, mut work }) = state.replacement.take() else {
            return;
        };
        let (Some(inner), Some(owner)) = (state.handler.upgrade(), &state.owner) else {
            return;
        };
        let handler = CoreHandler { inner };
        let Some(core) = handler.state() else {
            return;
        };
        work.jobs
            .push(spawn_sync_loop(owner.clone(), work.closed.clone()));
        handler.start_generation_dependents(&core, &handle, &mut work);
        state.handle = Some(handle);
        handler.install_work(work);
    }
}

impl CoreHandler {
    fn install_work(&self, work: GenerationWork) {
        let lifecycle = &self.inner.live_upgrade;
        let (generation, closed) = (work.generation, work.closed.clone());
        let has_activity = work.activity.strong_count() != 0;
        let mut active = lifecycle.work.lock().unwrap();
        *active = Some(work);
        if let Some(primary) = lifecycle.primary.get() {
            primary.ready(generation, closed.clone());
        }
        if has_activity {
            let handler = Arc::downgrade(&self.inner);
            tokio::spawn(async move {
                closed.await;
                if let Some(handler) = handler.upgrade() {
                    handler.live_upgrade.retire_work(generation);
                }
            });
        }
    }

    pub(crate) fn start_initial_sync(&self, owner: Arc<Owner>, handle: &ModuleHandle) {
        let mut work = GenerationWork::new(0, handle);
        work.jobs.push(spawn_sync_loop(owner, work.closed.clone()));
        *self.inner.live_upgrade.work.lock().unwrap() = Some(work);
    }

    pub(crate) fn start_scope_dependents(&self, core: &CoreState, handle: &ModuleHandle) {
        let lifecycle = &self.inner.live_upgrade;
        let mut work = lifecycle
            .work
            .lock()
            .unwrap()
            .take()
            .unwrap_or_else(|| GenerationWork::new(0, handle));
        self.start_generation_dependents(core, handle, &mut work);
        self.install_work(work);
    }

    fn start_generation_dependents(
        &self,
        core: &CoreState,
        handle: &ModuleHandle,
        work: &mut GenerationWork,
    ) {
        let closed = work.closed.clone();
        if handle.daemon_supports(activity_ledger::CAPABILITY) {
            core.manager.start_activity_ledger(
                &[activity_ledger::CAPABILITY.to_owned()],
                Arc::new(activity_ledger::ModuleActivitySender(handle.clone())),
            );
            work.activity = Arc::downgrade(&core.manager);
        }
        core.manager
            .set_ask_head_scope_reader(Arc::new(ScopeReader {
                handle: handle.clone(),
                closed: closed.clone(),
            }));
        work.jobs.extend(self.spawn_connection_refreshes(
            core,
            closed,
            self.inner.live_upgrade.import_done.clone(),
            self.inner.live_upgrade.location_position.clone(),
        ));
    }
}

struct ScopeReader {
    handle: ModuleHandle,
    closed: Closed,
}

#[async_trait::async_trait]
impl AskHeadScopeReader for ScopeReader {
    async fn parent(&self, parent: &ScopeParent) -> Result<ScopeStamp, String> {
        tokio::select! {
            biased;
            () = self.closed.clone() => Err("scope reader connection closed".to_owned()),
            result = self.handle.parent(parent) => result,
        }
    }
}

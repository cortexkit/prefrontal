//! Scope publication across an announced daemon reconnect.

use super::current::{clear_failed_scope_owner_registration, clear_scope_owner_registration};
use super::upgrade_readiness::{Publication, Readiness, ResendGeneration, RunScopeReadiness};
use super::*;
use tokio::time::Instant;

#[cfg(test)]
#[path = "scope_owner_repair_tests.rs"]
mod tests;

#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum Phase {
    #[default]
    Initial,
    Hook,
    Seeded,
    Ready,
    Repaired,
    Failed,
}

type FailureHandler = Arc<dyn Fn(u64, UnscopedReason) + Send + Sync>;

#[derive(Default)]
pub(super) struct RepairState {
    connection: Option<u64>,
    resend_enabled: bool,
    announced_target: Option<u64>,
    phase: Phase,
    retain_registration: bool,
    hook_scopes: HashMap<String, u64>,
    attempted_ends: HashSet<(String, u64)>,
    unconfirmed: HashSet<String>,
    failure: Option<FailureHandler>,
}

pub(super) struct Repair {
    state: Mutex<RepairState>,
    changed: watch::Sender<()>,
}

pub(super) struct SyncRegistration<P: ScopeSyncPort> {
    owner: Arc<ScopeOwner<P>>,
    connection: Option<u64>,
}

impl<P: ScopeSyncPort> Drop for SyncRegistration<P> {
    fn drop(&mut self) {
        let repair = self.owner.repair.lock();
        if !repair.retain_registration && repair.connection == self.connection {
            clear_scope_owner_registration(self.owner.as_ref());
        }
    }
}

impl Default for Repair {
    fn default() -> Self {
        Self {
            state: Mutex::default(),
            changed: watch::channel(()).0,
        }
    }
}

impl RepairState {
    fn readiness(&self) -> Readiness {
        match self.phase {
            Phase::Initial => Readiness::Ready(0),
            Phase::Hook | Phase::Seeded => Readiness::Waiting,
            Phase::Ready | Phase::Repaired => {
                Readiness::Ready(self.connection.expect("resumed connection"))
            }
            Phase::Failed => Readiness::Failed,
        }
    }

    fn repair_published(&self, image: &resume::ResumeImage, reference: &str, epoch: u64) -> bool {
        self.phase == Phase::Repaired
            && !self.unconfirmed.contains(reference)
            && image.has_record_at(reference, epoch)
    }

    pub(super) fn is_current(&self, connection: Option<u64>) -> bool {
        self.connection == connection && self.phase != Phase::Failed
    }

    fn open_pending(&self) -> bool {
        !matches!(self.phase, Phase::Initial | Phase::Repaired)
    }

    pub(super) fn check_apply(
        &self,
        connection: Option<u64>,
        change: &RunScopeChange,
    ) -> Result<(), ScopeCallError> {
        let allowed = match change {
            RunScopeChange::Open(_) => !self.open_pending(),
            RunScopeChange::End(_) => {
                matches!(self.phase, Phase::Initial | Phase::Ready | Phase::Repaired)
            }
        };
        if !self.is_current(connection) || !allowed {
            return Err(ScopeCallError::ConnectionClosed);
        }
        Ok(())
    }
}

impl<P: ScopeSyncPort> RunScopeReadiness for ScopeOwner<P> {
    fn changed(&self) -> watch::Receiver<()> {
        self.repair.changed.subscribe()
    }

    fn readiness(&self) -> Readiness {
        self.repair.lock().readiness()
    }

    fn resend_generation(&self) -> Option<ResendGeneration> {
        let state = self.repair.lock();
        state.resend_enabled.then(|| match state.readiness() {
            Readiness::Ready(current) => match state.announced_target {
                Some(target) => ResendGeneration::Retiring { current, target },
                None => ResendGeneration::Ready(current),
            },
            Readiness::Waiting => {
                ResendGeneration::Starting(state.connection.expect("replacement generation"))
            }
            Readiness::Failed => ResendGeneration::Failed,
        })
    }

    fn publication(&self, selector: &subc_client_rs::ScopeSelector) -> Publication {
        if !matches!(&selector.owner, Principal::Reserved { module_id } if module_id == &self.core_module_id)
        {
            return Publication::Current;
        }
        let reference = selector.scope_ref.as_str();
        let Some(epoch) = selector.scope_epoch else {
            // A selector without an epoch must not silently use a different one.
            return Publication::Ended;
        };
        match self.scope_epoch_live(reference, epoch) {
            Ok(true) => {}
            Ok(false) => return Publication::Ended,
            Err(_) => return Publication::Unavailable,
        }
        let repair = self.repair.lock();
        if (repair.phase == Phase::Ready && repair.hook_scopes.get(reference) == Some(&epoch))
            || repair.repair_published(&self.resume_image, reference, epoch)
        {
            Publication::Current
        } else {
            Publication::Pending
        }
    }

    fn start_if_ready(&self, generation: u64, start: &mut dyn FnMut()) -> bool {
        let repair = self.repair.lock();
        if repair.readiness() != Readiness::Ready(generation) {
            return false;
        }
        start();
        true
    }

    fn start_if_resend_ready(&self, generation: u64, start: &mut dyn FnMut()) -> bool {
        let repair = self.repair.lock();
        if repair.announced_target.is_some() || repair.readiness() != Readiness::Ready(generation) {
            return false;
        }
        start();
        true
    }

    fn wait_for_repair<'a>(
        &'a self,
        selector: &'a subc_client_rs::ScopeSelector,
        deadline: Instant,
    ) -> std::pin::Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            if let Some(epoch) = selector.scope_epoch {
                let _ = self
                    .wait_reconnect_scope_publication(&selector.scope_ref, epoch, deadline)
                    .await;
            }
        })
    }
}

impl<P: ScopeSyncPort> ScopeOwner<P> {
    pub(super) fn register_sync_loop(self: &Arc<Self>) -> SyncRegistration<P>
    where
        P: 'static,
    {
        let repair = self.repair.lock();
        set_current_scope_owner(self.clone());
        SyncRegistration {
            owner: self.clone(),
            connection: repair.connection,
        }
    }

    /// An announced upgrade ends the old sync loop but keeps the same owner.
    /// Reserve its registration before the old connection can close.
    pub fn retain_scope_owner_for_upgrade(self: &Arc<Self>)
    where
        P: 'static,
    {
        let mut repair = self.repair.lock();
        repair.retain_registration = true;
        set_current_scope_owner(self.clone());
    }

    pub fn set_upgrade_resend_enabled(&self, enabled: bool) {
        self.repair.lock().resend_enabled = enabled;
        self.repair.notify();
    }

    pub fn announce_scope_reconnect(&self, target: u64) {
        self.repair.lock().announced_target = Some(target);
        self.repair.notify();
    }

    fn scope_epoch_live(
        &self,
        reference: &str,
        epoch: u64,
    ) -> Result<bool, prefrontal_core_store::CoreStoreError> {
        if let Some(run_id) = reference.strip_prefix("run:") {
            return Ok(self.store.owned_run_scope(run_id)?.is_some_and(|run| {
                run.lifecycle == prefrontal_core_store::run_scope::RunScopeLifecycle::Running
                    && u64::try_from(run.scope_epoch) == Ok(epoch)
            }));
        }
        let now = (self.clock)(now_ms());
        for records in [
            &self.coordinator.flow_reads,
            &self.coordinator.routing_operations,
        ] {
            if let Some(record) = records
                .lock()
                .expect("active scopes poisoned")
                .get(reference)
            {
                return Ok(record.scope_epoch == epoch
                    && record
                        .expires_at_ms
                        .is_none_or(|end| end > now.max(0) as u64));
            }
        }
        if let Some(row) = self.store.session_scope_for_ref(reference)? {
            return Ok(row.removed_at.is_none() && row.scope_epoch == epoch);
        }
        // A quick chat has a table of its own, because it belongs to no agent.
        if let Some(row) = self.store.quick_session_for_scope(reference)? {
            return Ok(row.restore_folder.is_none() && epoch == row.scope_epoch);
        }
        Ok(false)
    }
}

impl Repair {
    pub(super) fn lock(&self) -> std::sync::MutexGuard<'_, RepairState> {
        self.state.lock().expect("scope repair state poisoned")
    }

    fn notify(&self) {
        self.changed.send_replace(());
    }

    pub(super) fn sync_connection(&self) -> Option<Option<u64>> {
        let state = self.lock();
        matches!(state.phase, Phase::Initial | Phase::Ready | Phase::Repaired)
            .then_some(state.connection)
    }

    pub(super) fn apply_connection(
        &self,
        change: &RunScopeChange,
    ) -> Result<(Option<u64>, bool), ScopeCallError> {
        let state = self.lock();
        state.check_apply(state.connection, change)?;
        // The repair sync will settle omitted ends, even when this attempt's
        // reply is lost. No repair end gets a second wire attempt.
        let retry_busy = state.phase != Phase::Ready || !matches!(change, RunScopeChange::End(_));
        Ok((state.connection, retry_busy))
    }

    pub(super) async fn send<T>(
        &self,
        connection: Option<u64>,
        change: Option<&RunScopeChange>,
        request: impl Future<Output = Result<T, ScopeCallError>>,
    ) -> Result<T, ScopeCallError> {
        let mut request = std::pin::pin!(request);
        let mut started = false;
        std::future::poll_fn(|cx| {
            if started {
                return request.as_mut().poll(cx);
            }
            let state = self.lock();
            if !state.is_current(connection) {
                return std::task::Poll::Ready(Err(ScopeCallError::ConnectionClosed));
            }
            if let Some(change) = change {
                if let Err(error) = state.check_apply(connection, change) {
                    return std::task::Poll::Ready(Err(error));
                }
            }
            // The SDK captures the current transport on the first poll. Serialize
            // that poll with the cut so an old attempt cannot use the new wire.
            started = true;
            request.as_mut().poll(cx)
        })
        .await
    }

    pub(super) fn applied(&self, state: &mut RepairState, change: &RunScopeChange) {
        if state.phase == Phase::Repaired {
            if let RunScopeChange::Open(record) = change {
                state.unconfirmed.remove(&record.scope_ref);
            }
            self.notify();
        }
    }

    pub(super) fn open_pending(&self) -> bool {
        self.lock().open_pending()
    }

    async fn wait(
        &self,
        deadline: Instant,
        allowed: impl Fn(&RepairState) -> bool,
    ) -> Result<(), ScopeWaitError> {
        let mut changed = self.changed.subscribe();
        loop {
            if Instant::now() >= deadline {
                return Err(ScopeWaitError::Timeout);
            }
            {
                let state = self.lock();
                if state.phase == Phase::Failed {
                    return Err(ScopeWaitError::NoOwner);
                }
                if allowed(&state) {
                    return Ok(());
                }
            }
            tokio::time::timeout_at(deadline, changed.changed())
                .await
                .map_err(|_| ScopeWaitError::Timeout)?
                .map_err(|_| ScopeWaitError::NoOwner)?;
        }
    }

    pub(super) async fn wait_open(&self, deadline: Instant) -> Result<(), ScopeWaitError> {
        self.wait(deadline, |state| !state.open_pending()).await
    }
}

pub(super) fn retired_sync() -> SyncOutcome {
    SyncOutcome::Deferred("scope sync no longer belongs to a ready connection".into())
}

pub async fn lock_run_scope_open<'a>(
    owner: &dyn RunScopeOwner,
    coordinator: &'a PublicationCoordinator,
    deadline: Instant,
) -> Result<tokio::sync::MutexGuard<'a, ()>, ScopeWaitError> {
    loop {
        owner.wait_run_scope_open(deadline).await?;
        let publication = tokio::time::timeout_at(deadline, coordinator.lock())
            .await
            .map_err(|_| ScopeWaitError::Timeout)?;
        if Instant::now() >= deadline {
            return Err(ScopeWaitError::Timeout);
        }
        if !owner.run_scope_open_pending() {
            return Ok(publication);
        }
    }
}

impl<P: ScopeSyncPort> ScopeOwner<P> {
    pub(super) fn defer(&self, reason: String) -> SyncOutcome {
        let first = {
            let mut state = self.state.lock().expect("scope owner state poisoned");
            !std::mem::replace(&mut state.failing, true)
        };
        if first {
            (self.log)(&format!(
                "scope.sync deferred: {reason}; retrying on the next pass"
            ));
        }
        SyncOutcome::Deferred(reason)
    }

    fn go_unscoped(&self, reason: UnscopedReason, detail: &str) -> SyncOutcome {
        if let Some(client) = &self.consent_client {
            let _ = client.scope_unsupported(now_ms());
        }
        self.state
            .lock()
            .expect("scope owner state poisoned")
            .unscoped = Some(reason);
        self.synced.send_modify(|view| view.unscoped = Some(reason));
        (self.log)(&format!(
            "scope.sync unavailable ({detail}); core runs unscoped on this connection"
        ));
        SyncOutcome::Unscoped(reason)
    }

    /// The lifecycle sets this before reconnecting. A repair that loses sync
    /// support or authority reports the connection and reason to this handler.
    pub fn set_scope_reconnect_failure_handler(
        &self,
        handler: impl Fn(u64, UnscopedReason) + Send + Sync + 'static,
    ) {
        self.repair.lock().failure = Some(Arc::new(handler));
    }

    /// The lifecycle calls this at the old connection's cut, before the SDK
    /// installs the replacement. Late completions cannot update the new image.
    pub fn begin_scope_reconnect(&self, connection: u64) {
        let mut state = self.repair.lock();
        if state.phase == Phase::Failed
            || state
                .connection
                .is_some_and(|current| current >= connection)
        {
            return;
        }
        state.connection = Some(connection);
        state.phase = Phase::Hook;
        state.hook_scopes.clear();
        state.attempted_ends.clear();
        state.unconfirmed.clear();
        self.repair.notify();
    }

    /// The first-frame hook reads this image after the cut, under the publication
    /// lock it uses to filter locally ended scopes and allocate the hook generation.
    pub fn resume_scope_records(&self) -> Option<Vec<ScopeRecord>> {
        let mut records: Vec<_> = self.resume_image.records()?.into_values().collect();
        records.sort_unstable_by(|a, b| a.scope_ref.cmp(&b.scope_ref));
        Some(records)
    }

    /// After validating the hook reply, the lifecycle seeds the resumed owner
    /// from the exact records sent. The normal loop must derive a fresh set.
    pub fn seed_reconnected_scope_sync(
        &self,
        connection: u64,
        scopes: Vec<ScopeRecord>,
        accepted: AcceptedSync,
    ) -> Result<(), String> {
        let mut repair = self.repair.lock();
        if !repair.is_current(Some(connection)) || repair.phase != Phase::Hook {
            return Err("scope hook acceptance belongs to a retired connection".into());
        }
        self.settle_omitted_run_ends(&scopes)?;
        let epochs: HashMap<_, _> = scopes
            .iter()
            .map(|record| (record.scope_ref.clone(), record.scope_epoch))
            .collect();
        let mut state = self.state.lock().expect("scope owner state poisoned");
        seed_hook_carrier_listings(&mut state, &self.synced.borrow().scopes, &scopes);
        self.coordinator.register_connection();
        state.connection_registered = true;
        state.last_accepted = None;
        state.pending_sync_cause = Some(FullSyncCause::Reconnect);
        state.failing = false;
        state.run_end_flush_failing = false;
        self.resume_image.publish_sync(
            accepted.generation,
            &scopes,
            &accepted.results,
            &HashSet::new(),
            &self.synced,
        );
        self.synced.send_modify(|view| {
            view.last_sync_outcome = LastSyncOutcome::Accepted;
            view.unbuildable_runs.clear();
        });
        repair.hook_scopes = epochs;
        repair.phase = Phase::Seeded;
        self.repair.notify();
        Ok(())
    }

    /// After both hook acceptance and settings application, the lifecycle opens
    /// the loop's gate. Run-scope opens still wait for the loop's repair sync.
    pub fn mark_scope_reconnect_ready(&self, connection: u64) {
        let mut repair = self.repair.lock();
        if repair.is_current(Some(connection)) && repair.phase == Phase::Seeded {
            repair.phase = Phase::Ready;
            repair.announced_target = None;
            repair.retain_registration = false;
            self.repair.notify();
        }
    }

    /// When the lifecycle makes a terminal decision, wake the held in-process
    /// scope publishers without allowing them to send anything.
    pub fn fail_scope_reconnect(&self) {
        let mut repair = self.repair.lock();
        repair.phase = Phase::Failed;
        repair.retain_registration = false;
        clear_failed_scope_owner_registration(self);
        self.repair.notify();
    }

    /// A lifecycle-held call that needs a repair publication waits for the exact
    /// epoch, including across a deferral or a refusal retaining an older epoch.
    /// There is no additional wait on the initial connection.
    pub async fn wait_reconnect_scope_publication(
        &self,
        scope_ref: &str,
        scope_epoch: u64,
        deadline: Instant,
    ) -> Result<(), ScopeWaitError> {
        self.repair
            .wait(deadline, |state| {
                state.phase == Phase::Initial
                    || state.repair_published(&self.resume_image, scope_ref, scope_epoch)
            })
            .await
    }

    /// Run one pass: re-derive the set and send it if it changed since the
    /// last accepted sync on this connection.
    pub async fn sync_once(&self, now_ms: i64) -> SyncOutcome {
        let _sync = self.full_sync.lock().await;
        let Some(connection) = self.repair.sync_connection() else {
            return retired_sync();
        };
        self.sync_once_locked(now_ms, connection).await
    }

    pub(super) async fn sync_once_locked(
        &self,
        now_ms: i64,
        connection: Option<u64>,
    ) -> SyncOutcome {
        let outcome = self.sync_pass(now_ms, connection).await;
        let repair = self.repair.lock();
        if !repair.is_current(connection) && !matches!(outcome, SyncOutcome::Unscoped(_)) {
            return retired_sync();
        }
        self.synced.send_modify(|view| {
            view.last_sync_outcome = match &outcome {
                SyncOutcome::Sent { .. } | SyncOutcome::Unchanged => LastSyncOutcome::Accepted,
                _ => LastSyncOutcome::Deferred,
            };
            view.passes = view.passes.wrapping_add(1);
        });
        outcome
    }

    pub(super) fn defer_connection_sync(
        &self,
        connection: Option<u64>,
        reason: String,
    ) -> SyncOutcome {
        let repair = self.repair.lock();
        if repair.is_current(connection) {
            self.defer(reason)
        } else {
            retired_sync()
        }
    }

    pub(super) fn accept_connection_sync(
        &self,
        connection: Option<u64>,
        generation: u64,
        set: Vec<ScopeRecord>,
        accepted: AcceptedSync,
        carriers: &awaited_work_carriers::SessionCarrierListings,
    ) -> SyncOutcome {
        let mut repair = self.repair.lock();
        if !repair.is_current(connection) {
            return retired_sync();
        }
        let repairing = repair.phase == Phase::Ready;
        if repairing && accepted.generation != generation {
            return self
                .defer("scope repair reply carried a different publication generation".into());
        }
        let unconfirmed = if connection.is_some() {
            let applied: HashSet<_> = accepted
                .results
                .iter()
                .filter(|result| result.outcome != ScopeRecordOutcome::Refused)
                .map(|result| (result.scope_ref.as_str(), result.scope_epoch))
                .collect();
            set.iter()
                .filter(|record| {
                    !applied.contains(&(record.scope_ref.as_str(), record.scope_epoch))
                })
                .map(|record| record.scope_ref.clone())
                .collect()
        } else {
            HashSet::new()
        };
        carriers.remember(
            &mut self.state.lock().expect("scope owner state poisoned"),
            &set,
            &accepted.results,
        );
        let outcome = self.commit_accepted_sync(generation, set, accepted, repairing);
        if matches!(outcome, SyncOutcome::Sent { .. }) && connection.is_some() {
            repair.unconfirmed = unconfirmed;
            if repairing {
                repair.phase = Phase::Repaired;
                repair.attempted_ends.clear();
                repair.hook_scopes.clear();
                self.synced
                    .send_modify(|view| view.last_sync_outcome = LastSyncOutcome::Accepted);
            }
            self.repair.notify();
        }
        outcome
    }

    #[cfg(test)]
    pub(super) fn accepted(
        &self,
        generation: u64,
        set: Vec<ScopeRecord>,
        accepted: AcceptedSync,
    ) -> SyncOutcome {
        self.commit_accepted_sync(generation, set, accepted, false)
    }

    pub(super) fn scope_sync_unavailable(
        &self,
        connection: Option<u64>,
        cause: FullSyncCause,
        reason: UnscopedReason,
        detail: &str,
    ) -> SyncOutcome {
        let mut repair = self.repair.lock();
        if !repair.is_current(connection) {
            return retired_sync();
        }
        let outcome = self.go_unscoped(reason, detail);
        if let Some(connection) = connection.filter(|_| cause == FullSyncCause::Reconnect) {
            repair.phase = Phase::Failed;
            let failure = repair.failure.clone();
            drop(repair);
            if let Some(failure) = failure {
                failure(connection, reason);
            }
            self.repair.notify();
        }
        outcome
    }

    pub(super) fn settle_omitted_run_ends(&self, set: &[ScopeRecord]) -> Result<(), String> {
        let included: HashSet<_> = set
            .iter()
            .map(|record| (record.scope_ref.as_str(), record.scope_epoch))
            .collect();
        for row in self
            .store
            .unsettled_owned_run_scopes()
            .map_err(|e| e.to_string())?
        {
            if !included.contains(&(row.scope_ref.as_str(), row.scope_epoch as u64)) {
                self.store
                    .settle_run_scope_end(&row.run_id)
                    .map_err(|e| e.to_string())?;
            }
        }
        Ok(())
    }

    /// Flush durable ends. During repair, only scopes the hook published need
    /// an explicit end, and a lost reply must not cause a second attempt.
    pub(super) async fn flush_run_ends(
        &self,
        now_ms: i64,
        connection: Option<u64>,
    ) -> Result<(), String> {
        let _publication = self.coordinator.lock().await;
        let pending = self
            .store
            .unsettled_owned_run_scopes()
            .map_err(|e| e.to_string())?;
        if !self.scope_apply_supported && !pending.is_empty() {
            return Err("pending run scope cleanup requires scope.apply".into());
        }
        for row in pending {
            {
                let mut repair = self.repair.lock();
                if !repair.is_current(connection) {
                    return Err("cannot flush run ends on a retired connection".into());
                }
                let epoch = row.scope_epoch as u64;
                if repair.phase == Phase::Ready
                    && (repair.hook_scopes.get(&row.scope_ref) != Some(&epoch)
                        || !repair.attempted_ends.insert((row.scope_ref.clone(), epoch)))
                {
                    continue;
                }
            }
            let generation = self.next_generation(now_ms);
            let reply = tokio::time::timeout(
                SCOPE_SYNC_WAIT,
                self.apply_run_scope(
                    generation,
                    RunScopeChange::End(ScopeEnd::new(
                        row.scope_ref.clone(),
                        row.scope_epoch as u64,
                    )),
                ),
            )
            .await
            .map_err(|_| "run scope end timed out".to_owned())?
            .map_err(|e| e.to_string())?;
            let repair = self.repair.lock();
            if !repair.is_current(connection) {
                return Err("cannot settle run ends on a retired connection".into());
            }
            if reply.generation != generation
                || !reply.end_results.iter().any(|result| {
                    result.scope_ref == row.scope_ref
                        && result.scope_epoch == row.scope_epoch as u64
                        && matches!(
                            result.outcome,
                            subc_protocol::scope::ScopeEndOutcome::Ended
                                | subc_protocol::scope::ScopeEndOutcome::NotLive
                        )
                })
            {
                return Err("daemon refused run scope end".into());
            }
            self.store
                .settle_run_scope_end(&row.run_id)
                .map_err(|e| e.to_string())?;
        }
        Ok(())
    }
}

fn seed_hook_carrier_listings(
    state: &mut OwnerState,
    previous: &HashMap<String, u64>,
    scopes: &[ScopeRecord],
) {
    let records: HashMap<_, _> = scopes
        .iter()
        .map(|record| (record.scope_ref.as_str(), record))
        .collect();
    state.rich_ui_listed.retain(|reference, cached| {
        let Some(record) = records
            .get(reference.as_str())
            .filter(|record| previous.get(reference) == Some(&record.scope_epoch))
        else {
            return false;
        };
        let Some(accepted) = record
            .carriers
            .iter()
            .find(|entry| entry.principal == cached.principal)
        else {
            return false;
        };
        // Session listings store the rich-UI grant separately from targets
        // merged in for other purposes. Keep only targets the hook accepted.
        if let Some(accepted_targets) = &accepted.targets {
            if let Some(targets) = &mut cached.targets {
                targets.retain(|target| accepted_targets.contains(target));
                return !targets.is_empty();
            }
            cached.targets = Some(accepted_targets.clone());
        }
        true
    });
    if let Some(carrier) = state.rich_ui_carrier.as_deref().map(reserved) {
        for record in scopes
            .iter()
            .filter(|record| !matches!(record.kind, ScopeKind::Head | ScopeKind::Worker))
        {
            if let Some(entry) = record
                .carriers
                .iter()
                .find(|entry| entry.principal == carrier)
            {
                state
                    .rich_ui_listed
                    .insert(record.scope_ref.clone(), entry.clone());
            }
        }
    }
    state
        .awaited_work_listed
        .retain(|reference, (epoch, providers)| {
            let Some(record) = records
                .get(reference.as_str())
                .filter(|record| record.scope_epoch == *epoch)
            else {
                return false;
            };
            providers.retain(|provider| {
                record.carriers.iter().any(|entry| {
                    entry.principal == reserved(provider)
                        && entry.targets.as_ref().is_none_or(|targets| {
                            targets.iter().any(|target| target == PREFRONTAL_MODULE_ID)
                        })
                })
            });
            !providers.is_empty()
        });
}

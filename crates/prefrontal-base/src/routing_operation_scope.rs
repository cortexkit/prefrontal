//! Short-lived selection scopes for work that has no spending session yet.
//! These are per operation, never per project. Full sync retains an in-flight
//! operation across reconnects. Cancellation removes it, and expiry bounds how
//! long the daemon can retain a scope when the explicit end cannot be delivered.
use crate::scope_owner::{self, PublicationCoordinator, RunScopeChange, RunScopeOwner};
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use rand_core::{OsRng, RngCore};
use std::{path::Path, sync::Arc};
use subc_client_rs::ScopeSelector;
use subc_protocol::scope::{ScopeEnd, ScopeRecordOutcome};

pub struct OperationScope {
    owner: Arc<dyn RunScopeOwner>,
    coordinator: Arc<PublicationCoordinator>,
    reference: Option<String>,
    pub selector: ScopeSelector,
}

impl OperationScope {
    pub async fn begin(workdir: &Path) -> Result<Self, String> {
        let owner = scope_owner::current_scope_owner().ok_or("routing has no scope owner")?;
        Self::begin_with_owner(owner, workdir).await
    }

    pub async fn begin_with_owner(
        owner: Arc<dyn RunScopeOwner>,
        workdir: &Path,
    ) -> Result<Self, String> {
        if !owner.scope_apply_supported() {
            return Err("routing requires scope.apply".into());
        }
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
        owner
            .wait_run_scope_open(deadline)
            .await
            .map_err(|error| error.to_string())?;
        if owner.synced_view().borrow().passes == 0 {
            scope_owner::scope_set_changed();
            scope_owner::wait_next_sync_pass(scope_owner::SCOPE_SYNC_WAIT)
                .await
                .map_err(|error| error.to_string())?;
        }
        let mut bytes = [0u8; 16];
        OsRng
            .try_fill_bytes(&mut bytes)
            .map_err(|error| error.to_string())?;
        let reference = bytes
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        let record = owner
            .routing_operation_record(reference.clone(), workdir)
            .await?;
        let selector = crate::outbound_scope::core_scope_selector(
            &record.scope_ref,
            record.scope_epoch,
            &record.attributes,
            crate::routing_target::ROUTING_MODULE_ID,
        )
        .map_err(|error| error.message())?;
        let coordinator = owner.coordinator();
        let publication = scope_owner::lock_run_scope_open(owner.as_ref(), &coordinator, deadline)
            .await
            .map_err(|error| error.to_string())?;
        coordinator
            .routing_operations
            .lock()
            .expect("routing operation scopes poisoned")
            .insert(reference.clone(), record.clone());
        let mut scope = Self {
            owner: owner.clone(),
            coordinator: coordinator.clone(),
            reference: Some(reference.clone()),
            selector,
        };
        let generation = owner.next_generation(chrono::Utc::now().timestamp_millis());
        let reply = tokio::time::timeout_at(
            deadline.min(tokio::time::Instant::now() + scope_owner::SCOPE_SYNC_WAIT),
            owner.apply_run_scope(generation, RunScopeChange::Open(record)),
        )
        .await;
        let accepted = match reply {
            Ok(Ok(reply))
                if reply.results.iter().any(|result| {
                    result.scope_ref == reference
                        && result.scope_epoch == 1
                        && result.outcome != ScopeRecordOutcome::Refused
                }) =>
            {
                Ok(())
            }
            Ok(Ok(reply)) => Err(format!(
                "routing operation scope refused: {:?}",
                reply.results
            )),
            Ok(Err(error)) => Err(format!("routing operation scope: {error}")),
            Err(_) => Err("routing operation scope timed out".into()),
        };
        drop(publication);
        if let Err(error) = accepted {
            scope.finish().await;
            return Err(error);
        }
        Ok(scope)
    }

    pub async fn finish(&mut self) {
        if let Some(reference) = self.reference.take() {
            end(self.owner.clone(), self.coordinator.clone(), reference).await;
        }
    }
}

async fn end(
    owner: Arc<dyn RunScopeOwner>,
    coordinator: Arc<PublicationCoordinator>,
    reference: String,
) {
    let _publication = coordinator.lock().await;
    coordinator
        .routing_operations
        .lock()
        .expect("routing operation scopes poisoned")
        .remove(&reference);
    if owner.run_scope_end_deferred() {
        scope_owner::scope_set_changed();
        return;
    }
    let generation = owner.next_generation(chrono::Utc::now().timestamp_millis());
    match tokio::time::timeout(
        scope_owner::SCOPE_SYNC_WAIT,
        owner.apply_run_scope(generation, RunScopeChange::End(ScopeEnd::new(reference, 1))),
    )
    .await
    {
        Ok(Ok(reply))
            if reply.end_results.len() == 1
                && reply.end_results.iter().all(|result| {
                    matches!(
                        result.outcome,
                        subc_protocol::scope::ScopeEndOutcome::Ended
                            | subc_protocol::scope::ScopeEndOutcome::NotLive
                    )
                }) => {}
        Ok(Ok(reply)) => eprintln!(
            "[{PREFRONTAL_MODULE_ID}] routing operation scope end refused; full sync will retry: {:?}",
            reply.end_results
        ),
        Ok(Err(error)) => {
            eprintln!("[{PREFRONTAL_MODULE_ID}] routing operation scope end deferred to full sync: {error}")
        }
        Err(error) => eprintln!("[{PREFRONTAL_MODULE_ID}] routing operation scope end timed out: {error}"),
    }
    scope_owner::scope_set_changed();
}

impl Drop for OperationScope {
    fn drop(&mut self) {
        let Some(reference) = self.reference.take() else {
            return;
        };
        self.coordinator
            .routing_operations
            .lock()
            .expect("routing operation scopes poisoned")
            .remove(&reference);
        scope_owner::scope_set_changed();
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(end(self.owner.clone(), self.coordinator.clone(), reference));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scope_owner::{AcceptedApply, SyncedView};
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
    use subc_client_rs::{async_trait, ScopeCallError};
    use subc_protocol::scope::{ScopeKind, ScopeRecord};
    use tokio::sync::{watch, Notify};

    struct HeldOpen {
        coordinator: Arc<PublicationCoordinator>,
        view: watch::Sender<SyncedView>,
        generation: AtomicU64,
        opened: Notify,
        ended: Notify,
        ends: AtomicUsize,
    }
    impl crate::upgrade_readiness::ReadinessOwner for HeldOpen {}
    #[async_trait]
    impl RunScopeOwner for HeldOpen {
        fn synced_view(&self) -> watch::Receiver<SyncedView> {
            self.view.subscribe()
        }
        fn scope_apply_supported(&self) -> bool {
            true
        }
        fn coordinator(&self) -> Arc<PublicationCoordinator> {
            self.coordinator.clone()
        }
        fn next_generation(&self, _now: i64) -> u64 {
            self.generation.fetch_add(1, Ordering::SeqCst) + 1
        }
        async fn routing_operation_record(
            &self,
            reference: String,
            workdir: &Path,
        ) -> Result<ScopeRecord, String> {
            let mut record = ScopeRecord::new(reference, 1, ScopeKind::Ephemeral)
                .with_expires_at_ms(Some(u64::MAX));
            record.workdir = Some(workdir.to_string_lossy().into_owned());
            Ok(record)
        }
        async fn apply_run_scope(
            &self,
            _generation: u64,
            change: RunScopeChange,
        ) -> Result<AcceptedApply, ScopeCallError> {
            match change {
                RunScopeChange::Open(_) => {
                    self.opened.notify_one();
                    std::future::pending().await
                }
                RunScopeChange::End(_) => {
                    self.ends.fetch_add(1, Ordering::SeqCst);
                    self.ended.notify_one();
                    Err(ScopeCallError::Protocol(
                        "injected lost end reply; full sync repairs removal".into(),
                    ))
                }
            }
        }
    }

    #[tokio::test]
    async fn cancelling_an_inflight_scope_open_removes_it_and_attempts_an_end() {
        let owner = Arc::new(HeldOpen {
            coordinator: Arc::new(PublicationCoordinator::default()),
            view: watch::channel(SyncedView {
                passes: 1,
                ..Default::default()
            })
            .0,
            generation: AtomicU64::new(0),
            opened: Notify::new(),
            ended: Notify::new(),
            ends: AtomicUsize::new(0),
        });
        let pending = tokio::spawn({
            let owner = owner.clone();
            async move { OperationScope::begin_with_owner(owner, Path::new("/selection-folder")).await }
        });
        owner.opened.notified().await;
        assert_eq!(
            owner.coordinator.routing_operations.lock().unwrap().len(),
            1
        );
        pending.abort();
        match pending.await {
            Err(error) => assert!(error.is_cancelled()),
            Ok(_) => panic!("scope open must still be pending"),
        };
        assert!(owner
            .coordinator
            .routing_operations
            .lock()
            .unwrap()
            .is_empty());
        tokio::time::timeout(std::time::Duration::from_secs(1), owner.ended.notified())
            .await
            .unwrap();
        assert_eq!(owner.ends.load(Ordering::SeqCst), 1);
    }
}

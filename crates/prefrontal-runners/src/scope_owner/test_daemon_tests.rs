//! A daemon that keeps the scopes core publishes, for tests.

use super::{
    AcceptedApply, AcceptedSync, FlowCatalogPort, RunScopeChange, ScopeOwner, ScopeSyncPort,
    SyncOutcome,
};
use prefrontal_core_store::AlfonsoCoreStore;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use subc_client_rs::{async_trait, ScopeCallError};
use subc_protocol::scope::{
    ScopeEndOutcome, ScopeEndResult, ScopeRecord, ScopeRecordOutcome, ScopeRecordResult,
};

#[derive(Default)]
pub struct ScopeDaemon {
    pub records: Mutex<HashMap<String, ScopeRecord>>,
    pub calls: Mutex<Vec<RunScopeChange>>,
    pub refuse: std::sync::atomic::AtomicBool,
    pub pause_open: std::sync::atomic::AtomicBool,
    pub opened: tokio::sync::Notify,
    pub ended: tokio::sync::Notify,
}

fn accepted(record: &ScopeRecord) -> ScopeRecordResult {
    ScopeRecordResult {
        scope_ref: record.scope_ref.clone(),
        scope_epoch: record.scope_epoch,
        outcome: ScopeRecordOutcome::Created,
        code: None,
        message: None,
        version: Some(1),
        parent_state: record
            .parent
            .as_ref()
            .map(|_| subc_protocol::scope::ParentState::Linked),
    }
}

#[async_trait]
impl ScopeSyncPort for Arc<ScopeDaemon> {
    async fn scope_sync(
        &self,
        generation: u64,
        scopes: Vec<ScopeRecord>,
    ) -> Result<AcceptedSync, ScopeCallError> {
        let results = scopes.iter().map(accepted).collect();
        *self.records.lock().unwrap() = scopes
            .into_iter()
            .map(|record| (record.scope_ref.clone(), record))
            .collect();
        Ok(AcceptedSync {
            generation,
            results,
            ended: vec![],
        })
    }
    async fn scope_apply(
        &self,
        generation: u64,
        change: RunScopeChange,
    ) -> Result<AcceptedApply, ScopeCallError> {
        self.calls.lock().unwrap().push(change.clone());
        if self.refuse.load(std::sync::atomic::Ordering::SeqCst)
            && matches!(change, RunScopeChange::Open(_))
        {
            return Err(ScopeCallError::Refused {
                code: "test_refused".into(),
                message: "registration refused".into(),
                detail: None,
            });
        }
        let mut reply = AcceptedApply {
            generation,
            results: vec![],
            end_results: vec![],
            ended: vec![],
        };
        match change {
            RunScopeChange::Open(record) => {
                reply.results.push(accepted(&record));
                self.records
                    .lock()
                    .unwrap()
                    .insert(record.scope_ref.clone(), record);
                self.opened.notify_one();
                if self.pause_open.load(std::sync::atomic::Ordering::SeqCst) {
                    std::future::pending::<()>().await;
                }
            }
            RunScopeChange::End(end) => {
                self.records.lock().unwrap().remove(&end.scope_ref);
                reply.end_results.push(ScopeEndResult::new(
                    end.scope_ref,
                    end.scope_epoch,
                    ScopeEndOutcome::Ended,
                ));
                self.ended.notify_one();
            }
        }
        Ok(reply)
    }
}

pub async fn scope_owner(
    store: &Arc<AlfonsoCoreStore>,
    daemon: Arc<ScopeDaemon>,
) -> Arc<ScopeOwner<Arc<ScopeDaemon>>> {
    let owner = Arc::new(
        ScopeOwner::new(store.clone(), daemon, prefrontal_core::MODULE_ID)
            .with_scope_apply_supported(true)
            .with_flow_catalog_port(Arc::new(EmptyCatalog)),
    );
    assert!(matches!(
        owner.sync_once(crate::relay_custody::now_ms()).await,
        SyncOutcome::Sent { .. }
    ));
    owner
}

struct EmptyCatalog;

#[async_trait]
impl FlowCatalogPort for EmptyCatalog {
    async fn flow_catalog(&self) -> Result<Vec<serde_json::Value>, String> {
        Ok(vec![])
    }
}

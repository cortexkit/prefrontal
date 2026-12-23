//! Let Basal read complete files through AFT during one flow tool call, never
//! for the lifetime of the calling head's session.

use std::sync::Arc;
use std::time::Duration;

use subc_protocol::scope::{
    ParentState, ScopeAttributes, ScopeCarrier, ScopeEnd, ScopeKind, ScopeParent, ScopeRecord,
    ScopeRecordOutcome,
};
use subc_protocol::{ErrorBody, Principal};
use tokio::time::Instant;

use crate::scope_owner::{
    lock_run_scope_open, PublicationCoordinator, RunScopeChange, RunScopeOwner,
};

pub const FLOW_READ_SCOPE_UNAVAILABLE: &str = "flow_read_scope_unavailable";
const APPLY_WAIT: Duration = Duration::from_secs(5);

fn core() -> Principal {
    Principal::Reserved {
        module_id: prefrontal_core::MODULE_ID.into(),
    }
}

// Only core's relay-record IDs enter this namespace. Codemode run refs start
// with `run:`, so even a caller-supplied run ID cannot mint a file-read scope.
fn flow_read_ref(call_id: &str) -> String {
    format!("flow-read/{call_id}")
}

/// Whether `scope_ref` names one of core's per-call flow read scopes.
pub fn is_flow_read_ref(scope_ref: &str) -> bool {
    scope_ref.starts_with("flow-read/")
}

fn refusal(message: impl Into<String>) -> ErrorBody {
    ErrorBody::new(FLOW_READ_SCOPE_UNAVAILABLE, message)
}

pub struct ReadScope {
    pub record: ScopeRecord,
    owner: Arc<dyn RunScopeOwner>,
    coordinator: Arc<PublicationCoordinator>,
    armed: bool,
}

impl ReadScope {
    pub async fn for_tool(
        owner: Option<Arc<dyn RunScopeOwner>>,
        provider: &Principal,
        tool: &str,
        parent: ScopeParent,
        attributes: ScopeAttributes,
        call_id: &str,
        expires_at_ms: u64,
        deadline: Instant,
    ) -> Result<Option<Self>, ErrorBody> {
        if !matches!(provider, Principal::Reserved { module_id } if module_id == "basal")
            || tool != "flow"
        {
            return Ok(None);
        }
        if !crate::scope_owner::same_principal(&parent.owner, &core()) {
            return Err(refusal("flow reads require a core-owned head parent"));
        }
        let owner = owner.ok_or_else(|| refusal("core has no scope owner"))?;
        owner
            .wait_run_scope_parent(&parent.scope_ref, parent.scope_epoch, deadline)
            .await
            .map_err(|error| refusal(error.to_string()))?;
        let coordinator = owner.coordinator();
        let _publication = lock_run_scope_open(owner.as_ref(), &coordinator, deadline)
            .await
            .map_err(|error| refusal(error.to_string()))?;
        let view = owner.synced_view().borrow().clone();
        if !owner.scope_apply_supported()
            || !view.run_scopes_ready()
            || view.scopes.get(&parent.scope_ref) != Some(&parent.scope_epoch)
        {
            return Err(refusal(
                "the daemon has not accepted the live head scope or scope.apply",
            ));
        }
        let record = ScopeRecord::new(flow_read_ref(call_id), 1, ScopeKind::Ephemeral)
            .with_parent(Some(parent.clone()))
            .with_expires_at_ms(Some(expires_at_ms))
            .with_attributes(attributes)
            .with_carriers(vec![ScopeCarrier::new(Principal::Reserved {
                module_id: "basal".into(),
            })
            .with_targets(Some(vec!["aft".into()]))]);
        let lease = Self {
            record: record.clone(),
            owner,
            coordinator: coordinator.clone(),
            armed: true,
        };
        let apply_deadline = deadline.min(Instant::now() + APPLY_WAIT);
        tokio::time::timeout_at(apply_deadline, async {
            lease
                .coordinator
                .flow_reads
                .lock()
                .expect("flow read scopes poisoned")
                .insert(record.scope_ref.clone(), record.clone());
            loop {
                let generation = lease.owner.next_generation(crate::relay_custody::now_ms());
                match lease
                    .owner
                    .apply_run_scope(generation, RunScopeChange::Open(record.clone()))
                    .await
                {
                    Err(error)
                        if error.code() == Some(subc_protocol::error_codes::SCOPE_SYNC_STALE) =>
                    {
                        continue
                    }
                    Err(error) => {
                        return Err(refusal(format!(
                            "flow read scope registration failed: {error}"
                        )))
                    }
                    Ok(reply)
                        if reply.results.iter().any(|result| {
                            result.scope_ref == record.scope_ref
                                && result.scope_epoch == record.scope_epoch
                                && result.outcome != ScopeRecordOutcome::Refused
                                && result.parent_state == Some(ParentState::Linked)
                        }) =>
                    {
                        return Ok(())
                    }
                    Ok(_) => return Err(refusal("the daemon refused the flow read scope")),
                }
            }
        })
        .await
        .map_err(|_| refusal("flow read scope registration timed out"))??;
        Ok(Some(lease))
    }

    fn withdraw(&self) {
        self.coordinator
            .flow_reads
            .lock()
            .expect("flow read scopes poisoned")
            .remove(&self.record.scope_ref);
        crate::scope_owner::scope_set_changed();
    }

    pub async fn close(&mut self) {
        self.withdraw();
        end(
            self.owner.clone(),
            self.coordinator.clone(),
            self.record.scope_ref.clone(),
        )
        .await;
        self.armed = false;
    }
}

impl Drop for ReadScope {
    fn drop(&mut self) {
        if self.armed {
            self.withdraw();
            // Cancellation cannot await the daemon's end acknowledgement. End
            // asynchronously; the record's expires_at_ms still limits file reads
            // if the runtime or core process exits before cleanup completes.
            if let Ok(runtime) = tokio::runtime::Handle::try_current() {
                runtime.spawn(end(
                    self.owner.clone(),
                    self.coordinator.clone(),
                    self.record.scope_ref.clone(),
                ));
            }
        }
    }
}

async fn end(
    owner: Arc<dyn RunScopeOwner>,
    coordinator: Arc<PublicationCoordinator>,
    scope_ref: String,
) {
    let result = tokio::time::timeout(APPLY_WAIT, async {
        let _publication = coordinator.lock().await;
        if owner.run_scope_end_deferred() {
            return Ok(());
        }
        loop {
            let generation = owner.next_generation(crate::relay_custody::now_ms());
            let change = RunScopeChange::End(ScopeEnd::new(scope_ref.clone(), 1));
            match owner.apply_run_scope(generation, change).await {
                Err(error)
                    if error.code() == Some(subc_protocol::error_codes::SCOPE_SYNC_STALE) =>
                {
                    continue
                }
                result => return result.map(|_| ()),
            }
        }
    })
    .await;
    if !matches!(result, Ok(Ok(_))) {
        eprintln!(
            "[flow-relay] could not end {scope_ref}; full sync or daemon expiry will withdraw it"
        );
    }
}

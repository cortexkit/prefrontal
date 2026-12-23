use super::*;
use crate::host_scope::ValidatedRegistration;
use crate::scope_bind_proof::{
    self, BindProofMaterial, BindProofSupport, Capabilities, RegisterReply,
};
use prefrontal_core_store::session_scope::HeadRegistrationAuthority;
use subc_protocol::ErrorBody;

impl<P: ScopeSyncPort> ScopeOwner<P> {
    pub async fn register_head_scope(
        &self,
        registration: ValidatedRegistration,
    ) -> Result<RegisterReply, ErrorBody> {
        self.publish_head_registration(
            registration.scope_ref,
            registration.scope_epoch,
            registration.support,
            Some(&registration.authority),
        )
        .await
    }

    #[cfg(test)]
    pub(super) async fn register_test_head_scope(
        &self,
        scope_ref: String,
        expected_epoch: u64,
        host_support: Option<BindProofSupport>,
    ) -> Result<RegisterReply, ErrorBody> {
        self.publish_head_registration(scope_ref, expected_epoch, host_support, None)
            .await
    }

    async fn publish_head_registration(
        &self,
        scope_ref: String,
        expected_epoch: u64,
        host_support: Option<BindProofSupport>,
        authority: Option<&HeadRegistrationAuthority>,
    ) -> Result<RegisterReply, ErrorBody> {
        if !self.replace_if_idle_supported || !self.scope_apply_supported {
            return Err(scope_bind_proof::unavailable());
        }
        let protected = Capabilities {
            bind_proof: self.bind_proof_supported,
            replace_if_idle: self.replace_if_idle_supported,
        }
        .protects(host_support);
        // Keep the background sync from sending the candidate a second time
        // before the first result can discard it or commit it.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let _sync = tokio::time::timeout_at(deadline, self.full_sync.lock())
            .await
            .map_err(scope_bind_proof::unavailable_error)?;
        let connection = self
            .repair
            .sync_connection()
            .ok_or_else(scope_bind_proof::unavailable)?;
        let needs_sync = self
            .state
            .lock()
            .expect("scope owner state poisoned")
            .last_accepted
            .is_none();
        if needs_sync
            && !matches!(
                tokio::time::timeout_at(deadline, self.sync_once_locked(now_ms(), connection))
                    .await,
                Ok(SyncOutcome::Sent { .. } | SyncOutcome::Unchanged)
            )
        {
            return Err(scope_bind_proof::unavailable());
        }
        let guard = tokio::time::timeout_at(deadline, self.coordinator.lock())
            .await
            .map_err(scope_bind_proof::unavailable_error)?;
        let row = self
            .store
            .session_scope_for_ref(&scope_ref)
            .map_err(scope_bind_proof::unavailable_error)?
            .filter(|row| {
                row.kind == SessionScopeKind::Head
                    && row.removed_at.is_none()
                    && row.scope_epoch == expected_epoch
            })
            .ok_or_else(scope_bind_proof::unavailable)?;
        // Describe can raise the durable floor, but its bounded tombstones do
        // not survive a daemon restart. Never reuse an epoch core already offered.
        let daemon_epoch = tokio::time::timeout_at(
            deadline,
            self.repair.send(
                connection,
                None,
                self.port
                    .scope_epoch(reserved(&self.core_module_id), scope_ref.clone()),
            ),
        )
        .await
        .map_err(scope_bind_proof::unavailable_error)?
        .map_err(scope_bind_proof::unavailable_error)?
        .unwrap_or(0);
        let next_epoch = self
            .store
            .session_scope_epoch_floor(&scope_ref)
            .map_err(scope_bind_proof::unavailable_error)?
            .ok_or_else(scope_bind_proof::unavailable)?
            .max(daemon_epoch)
            .checked_add(1)
            .ok_or_else(scope_bind_proof::unavailable)?;
        let material = protected.then(BindProofMaterial::mint).transpose()?;
        {
            let repair = self.repair.lock();
            if !repair.is_current(connection)
                || !self
                    .store
                    .stage_host_head_scope_registration(
                        &row,
                        next_epoch,
                        material.as_ref().map(|m| m.sha256.as_str()),
                        authority,
                    )
                    .map_err(scope_bind_proof::unavailable_error)?
            {
                return Err(scope_bind_proof::unavailable());
            }
            let mut state = self.state.lock().expect("scope owner state poisoned");
            state.last_accepted = None;
            state.pending_sync_cause = Some(FullSyncCause::HeadEpoch);
        }
        scope_set_changed();
        // Publish the head and its live children together. A head-only apply
        // leaves workers naming the retired parent epoch until another pass.
        drop(guard);
        let outcome =
            tokio::time::timeout_at(deadline, self.sync_once_locked(now_ms(), connection))
                .await
                .map_err(scope_bind_proof::unavailable_error)?;
        if let SyncOutcome::Sent { refused, .. } = &outcome {
            if refused
                .iter()
                .any(|(scope, code)| scope == &scope_ref && code == scope_bind_proof::EPOCH_IN_USE)
            {
                return Err(scope_bind_proof::epoch_in_use());
            }
        }
        if !matches!(outcome, SyncOutcome::Sent { .. } | SyncOutcome::Unchanged)
            || self.synced.borrow().scopes.get(&scope_ref) != Some(&next_epoch)
            || !self
                .store
                .session_scope_for_ref(&scope_ref)
                .map_err(scope_bind_proof::unavailable_error)?
                .is_some_and(|current| {
                    current.removed_at.is_none()
                        && current.scope_epoch == next_epoch
                        && current.bound_session == row.bound_session
                })
        {
            return Err(scope_bind_proof::unavailable());
        }
        Ok(RegisterReply {
            scope: crate::host_scope::ScopeIdentity {
                owner: reserved(&self.core_module_id),
                scope_ref,
                scope_epoch: next_epoch,
            },
            bind_proof: material.map(|m| m.proof),
        })
    }

    pub(super) fn finish_head_registrations<'a>(
        &self,
        set: &'a [ScopeRecord],
        results: &[ScopeRecordResult],
    ) -> Result<HashSet<&'a str>, String> {
        let mut rejected = HashSet::new();
        for record in set.iter().filter(|r| r.kind == ScopeKind::Head) {
            let Some(result) = results
                .iter()
                .find(|r| r.scope_ref == record.scope_ref && r.scope_epoch == record.scope_epoch)
            else {
                continue;
            };
            if result.outcome != ScopeRecordOutcome::Refused {
                self.store
                    .finish_head_scope_registration(
                        &record.scope_ref,
                        record.scope_epoch,
                        true,
                        now_ms(),
                    )
                    .map_err(|_| "commit repaired head registration failed".to_owned())?;
                continue;
            }
            let discarded = self
                .store
                .discard_head_scope_registration(&record.scope_ref, record.scope_epoch)
                .map_err(|_| {
                    "could not discard the head scope registration the daemon refused".to_owned()
                })?;
            if discarded {
                rejected.insert(record.scope_ref.as_str());
                (self.log)(&format!(
                    "discarded head registration {} at epoch {}: the daemon refused it ({})",
                    record.scope_ref,
                    record.scope_epoch,
                    result.code.as_deref().unwrap_or("unknown")
                ));
            }
        }
        Ok(rejected)
    }
}

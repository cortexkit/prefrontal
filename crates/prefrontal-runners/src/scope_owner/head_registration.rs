use super::*;

impl<P: ScopeSyncPort> ScopeOwner<P> {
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

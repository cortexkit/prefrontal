use super::{provider_preflight_scope, session_scope::SessionScope, BrocaLanesBackend};
use crate::fetch_plan::production::SubcPreflightPort;
use prefrontal_core_store::{session_scope::SessionScopeRow, CoreStoreError};
use tokio::time::Instant;

#[cfg(any(test, feature = "test-support"))]
pub(super) struct PreflightProbe {
    pub read: Box<dyn Fn(&str) -> Result<Option<SessionScopeRow>, CoreStoreError> + Send + Sync>,
    pub provider_calls: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

impl BrocaLanesBackend {
    pub(super) async fn lane_preflight_scope_row(
        &self,
        scope: &SessionScope,
        startup_deadline: Option<Instant>,
    ) -> Result<Option<SessionScopeRow>, String> {
        let store = &self.shared.manager.store;
        let scope_ref = &scope.selector.scope_ref;
        let row = if let Some(deadline) = startup_deadline {
            let store = store.clone();
            let scope_ref = scope_ref.clone();
            #[cfg(any(test, feature = "test-support"))]
            let probe = self.shared.preflight_probe.clone();
            retry_scope_read(deadline, move || {
                #[cfg(any(test, feature = "test-support"))]
                if let Some(probe) = &probe {
                    return (probe.read)(&scope_ref);
                }
                store.session_scope_for_ref(&scope_ref)
            })
            .await
        } else {
            store.session_scope_for_ref(scope_ref)
        }
        .map_err(|error| error.to_string())?
        .filter(|row| row.scope_ref == *scope_ref && row.removed_at.is_none());
        // A successful retry can see a newer binding or a removed scope. Both
        // preflights must stay on the selector that the reader reattached.
        if row
            .as_ref()
            .is_some_and(|row| Some(row.scope_epoch) != scope.selector.scope_epoch)
        {
            return Err("lane_preflight_scope_epoch_changed".into());
        }
        Ok(row)
    }

    pub(super) async fn lane_preflighter(
        &self,
        scope: &SessionScope,
        startup_deadline: Option<Instant>,
    ) -> Result<crate::fetch_plan::preflight::Preflighter<SubcPreflightPort>, String> {
        let machine_id = self
            .shared
            .manager
            .store
            .get_local_machine_binding()
            .ok()
            .flatten()
            .map(|binding| binding.machine_id)
            .unwrap_or_default();
        let row = self
            .lane_preflight_scope_row(scope, startup_deadline)
            .await?
            .ok_or("lane_preflight_scope_unavailable")?;
        Ok(crate::fetch_plan::production::head_preflighter_with_port(
            self.lane_preflight_port(startup_deadline),
            &machine_id,
            provider_preflight_scope(&row)?,
        ))
    }

    pub(super) fn lane_preflight_port(
        &self,
        startup_deadline: Option<Instant>,
    ) -> SubcPreflightPort {
        let port = SubcPreflightPort::new(&self.shared.manager.core_ctx.connection_file)
            .with_startup_deadline(startup_deadline);
        #[cfg(any(test, feature = "test-support"))]
        if let Some(probe) = &self.shared.preflight_probe {
            let calls = probe.provider_calls.clone();
            let mut port = port;
            port.test_scoped_call = Some(Box::new(move |_, _, _, _| {
                calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                serde_json::json!({"tools": []})
            }));
            return port;
        }
        port
    }
}

async fn retry_scope_read(
    deadline: Instant,
    read: impl Fn() -> Result<Option<SessionScopeRow>, CoreStoreError> + Clone + Send + 'static,
) -> Result<Option<SessionScopeRow>, CoreStoreError> {
    crate::fetch_plan::production::retry_startup_read(
        deadline,
        || {
            let read = read.clone();
            async move {
                // Pool checkout can block for seconds. Keep the setup deadline
                // and caller cancellation observable while the read finishes.
                tokio::task::spawn_blocking(read)
                    .await
                    .map_err(|error| CoreStoreError::new(error.to_string()))?
            }
        },
        CoreStoreError::read_pool_exhausted,
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};
    use std::{
        sync::{
            atomic::{AtomicUsize, Ordering},
            Arc, Mutex,
        },
        time::Duration,
    };

    #[tokio::test]
    async fn detached_reader_scope_read_recovers_after_real_pool_exhaustion() {
        let scratch = ScratchDir::new("sidekick-recovery-read");
        let path = scratch.path().join("core.db");
        let store = Arc::new(
            open_migrated_for_tests(&dev_descriptor(
                prefrontal_core::MODULE_ID,
                path.to_str().unwrap(),
            ))
            .unwrap(),
        );
        let parent = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        rusqlite::Connection::open(&path).unwrap().execute(
            "INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,agent_id,bound_session,created_at,updated_at) VALUES (?1,'head',1,'opencode','agent_head','opencode:caller',1,1)",
            [parent],
        ).unwrap();
        let binding = prefrontal_core_store::session_scope::NewSidekickScope {
            session: "sidekick-recovery-read".into(),
            request_id: "sk_worker_recovery_read".into(),
            task_position: 1,
            binding_root: scratch.path().display().to_string(),
            tools_json: r#"["aft"]"#.into(),
            parent_ref: Some(parent.into()),
            expires_at_ms: None,
        };
        let registered = store
            .register_sidekick_session_scope(&binding, 1)
            .unwrap()
            .unwrap();
        let held = Arc::new(Mutex::new(Some(store.exhaust_read_pool_for_test())));
        let attempts = Arc::new(AtomicUsize::new(0));
        let recovered = {
            let attempts = attempts.clone();
            let scope_ref = registered.scope_ref.clone();
            retry_scope_read(Instant::now() + Duration::from_secs(30), move || {
                let result = store.session_scope_for_ref(&scope_ref);
                if attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                    assert!(result
                        .as_ref()
                        .is_err_and(|error| error.read_pool_exhausted()));
                    // Release only after the actual checkout has timed out.
                    drop(held.lock().unwrap().take());
                }
                result
            })
            .await
            .unwrap()
            .unwrap()
        };
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
        assert_eq!(recovered.scope_ref, registered.scope_ref);
        assert_eq!(recovered.scope_epoch, registered.scope_epoch);
        assert_eq!(recovered.removed_at, None);
    }
}

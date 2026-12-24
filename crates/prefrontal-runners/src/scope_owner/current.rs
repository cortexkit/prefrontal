//! The scope owner of the current daemon connection.

use super::upgrade_readiness::{clear_readiness_owner, set_readiness_owner};
use super::{RunScopeOwner, SyncedView};
use std::sync::{Arc, Mutex, OnceLock};
use tokio::sync::watch;

fn current_owner_slot() -> &'static Mutex<Option<Arc<dyn RunScopeOwner>>> {
    static OWNER: OnceLock<Mutex<Option<Arc<dyn RunScopeOwner>>>> = OnceLock::new();
    OWNER.get_or_init(Mutex::default)
}

pub(super) fn registered_view() -> &'static Mutex<Option<watch::Receiver<SyncedView>>> {
    static VIEW: OnceLock<Mutex<Option<watch::Receiver<SyncedView>>>> = OnceLock::new();
    VIEW.get_or_init(|| Mutex::new(None))
}

pub fn current_scope_owner() -> Option<Arc<dyn RunScopeOwner>> {
    current_owner_slot()
        .lock()
        .expect("current scope owner poisoned")
        .clone()
}

pub fn set_current_scope_owner(owner: Arc<dyn RunScopeOwner>) {
    let mut current = current_owner_slot()
        .lock()
        .expect("current scope owner poisoned");
    *registered_view()
        .lock()
        .expect("scope view registration poisoned") = Some(owner.synced_view());
    set_readiness_owner(owner.clone());
    *current = Some(owner);
}

/// Closing an old connection must not erase the owner of its replacement.
pub fn clear_current_scope_owner(owner: &Arc<dyn RunScopeOwner>) -> bool {
    clear_scope_owner_registration(owner.as_ref())
}

pub(super) fn clear_scope_owner_registration(owner: &dyn RunScopeOwner) -> bool {
    clear_registration(owner, false)
}

pub(super) fn clear_failed_scope_owner_registration(owner: &dyn RunScopeOwner) {
    clear_registration(owner, true);
}

fn clear_registration(owner: &dyn RunScopeOwner, failed: bool) -> bool {
    let mut current = current_owner_slot()
        .lock()
        .expect("current scope owner poisoned");
    if current
        .as_ref()
        .is_some_and(|registered| std::ptr::addr_eq(registered.as_ref(), owner))
    {
        clear_readiness_owner(failed);
        *current = None;
        *registered_view()
            .lock()
            .expect("scope view registration poisoned") = None;
        true
    } else {
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scope_owner::upgrade_readiness::{current_readiness_owner, Readiness};
    use subc_client_rs::{async_trait, ScopeCallError};

    #[test]
    fn failed_upgrade_clears_the_owner_after_the_old_loop_exits() {
        use crate::scope_owner::{AcceptedSync, ScopeOwner, ScopeSyncPort};
        use subc_protocol::scope::ScopeRecord;

        struct NoWire;
        #[async_trait]
        impl ScopeSyncPort for NoWire {
            async fn scope_sync(
                &self,
                _: u64,
                _: Vec<ScopeRecord>,
            ) -> Result<AcceptedSync, ScopeCallError> {
                panic!("registration does not send a sync")
            }
        }
        let scratch = prefrontal_core_store::ScratchDir::new("hold-owner");
        let store =
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                prefrontal_core::MODULE_ID,
                scratch.path().join("store.sqlite").to_string_lossy(),
            ))
            .unwrap();
        let owner = Arc::new(ScopeOwner::new(
            Arc::new(store),
            NoWire,
            prefrontal_core::MODULE_ID,
        ));
        let retiring_loop = owner.register_sync_loop();
        owner.retain_scope_owner_for_upgrade();
        drop(retiring_loop);
        let held = current_scope_owner().expect("old loop exit must leave the owner registered");
        owner.begin_scope_reconnect(1);
        assert_eq!(
            held.upgrade_readiness().unwrap().readiness(),
            Readiness::Waiting
        );
        owner.fail_scope_reconnect();
        assert_eq!(
            held.upgrade_readiness().unwrap().readiness(),
            Readiness::Failed
        );
        assert!(
            current_scope_owner().is_none(),
            "failure must not leave an owner registered"
        );
        assert_eq!(
            current_readiness_owner()
                .unwrap()
                .upgrade_readiness()
                .unwrap()
                .readiness(),
            Readiness::Failed
        );
        drop(held);
        drop(owner);
        assert!(
            current_readiness_owner().is_none(),
            "the terminal lookup must not retain the owner"
        );
    }
}

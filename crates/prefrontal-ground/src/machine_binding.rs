//! Machine binding and the rebind verb's ordering contract:
//! a RE-KEYED machine is a NEW device, not a changed one - the fed keypair
//! mints as a pair into one file, and a fresh keygen has no continuity
//! anywhere in the account plane (no roster row, no supersession; the
//! pairing path treats it as first contact). The operator's pairing ceremony
//! comes FIRST; agent.rebind_machine is the second step after it, never an
//! alternative - a rebind that appears to fix a re-keyed machine while the
//! transport still refuses it is the failure mode this ordering prevents.
//! (Re-enrollment with the same key file changes nothing; both keys survive.)

use std::sync::{Arc, Mutex, PoisonError};

use prefrontal_core_store::agent_registry::{AgentResidence, MachineBindingRow};
use prefrontal_core_store::AlfonsoCoreStore;

use crate::residence::ResidenceError;

/// The local machine id last established with `ensure_local_machine_binding`
/// against one store, shared by every [`MachineBindingRegistry`] built over
/// that store.
///
/// The runtime builds a fresh registry for each residence dispatch, so it owns
/// one cell alongside its store and hands it to each registry it builds; a
/// cell must only be shared between registries over the same store.
///
/// The cell only lets residence validation skip the ensure; it never replaces
/// the read of the residence's own binding row, which stays authoritative.
/// That read is what notices another writer: a re-keyed local row comes back
/// under an id that no longer matches the cell, so validation ensures again,
/// and a deleted row comes back missing and is refused as before.
pub type EstablishedLocalMachine = Arc<Mutex<Option<String>>>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalMachineBinding {
    pub machine_id: String,
    pub local_identity: String,
    pub rebind_generation: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResidenceBinding {
    Local(LocalMachineBinding),
    PairedRemote(MachineBindingRow),
}

#[derive(Clone)]
pub struct MachineBindingRegistry {
    store: Arc<AlfonsoCoreStore>,
    local_identity: Arc<str>,
    established_local: EstablishedLocalMachine,
    /// How many times this registry (and its clones) asked the store to
    /// ensure the local row, so tests can see when the ensure is reused.
    #[cfg(test)]
    store_ensures: Arc<std::sync::atomic::AtomicUsize>,
}

impl MachineBindingRegistry {
    pub fn new(store: Arc<AlfonsoCoreStore>, local_identity: impl Into<String>) -> Self {
        Self {
            store,
            local_identity: Arc::from(local_identity.into()),
            established_local: EstablishedLocalMachine::default(),
            #[cfg(test)]
            store_ensures: Arc::default(),
        }
    }

    /// Share `established_local` with other registries over the same store, so
    /// an ensure done through one of them is reused by the rest.
    pub fn with_established_local(mut self, established_local: EstablishedLocalMachine) -> Self {
        self.established_local = established_local;
        self
    }

    fn is_established_local(&self, machine_id: &str) -> bool {
        self.established_local
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_deref()
            == Some(machine_id)
    }

    /// Return the local machine binding, creating the local row when absent.
    ///
    /// Always asks the store (this is the creation path) and records the
    /// result so later residence validation sharing this registry's
    /// established-local cell can reuse it.
    pub fn ensure_local(&self) -> Result<LocalMachineBinding, ResidenceError> {
        self.require_local_identity()?;
        #[cfg(test)]
        self.store_ensures
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let row = self.store.ensure_local_machine_binding().map_err(|error| {
            ResidenceError::health_unreachable(format!("machine_binding_store: {error}"))
        })?;
        *self
            .established_local
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(row.machine_id.clone());
        Ok(self.local_binding(row.machine_id))
    }

    fn require_local_identity(&self) -> Result<(), ResidenceError> {
        if self.local_identity.trim().is_empty() {
            return Err(ResidenceError::health_unreachable("local_identity_missing"));
        }
        Ok(())
    }

    fn local_binding(&self, machine_id: String) -> LocalMachineBinding {
        LocalMachineBinding {
            machine_id,
            local_identity: self.local_identity.to_string(),
            // The schema permits one local row and local rows carry no remote rebind
            // metadata. Its first durable mint is therefore generation one.
            rebind_generation: 1,
        }
    }

    pub fn read(&self, machine_id: &str) -> Result<Option<MachineBindingRow>, ResidenceError> {
        self.store.get_machine_binding(machine_id).map_err(|error| {
            ResidenceError::health_unreachable(format!("machine_binding_store: {error}"))
        })
    }

    pub fn validate_residence(
        &self,
        residence: &AgentResidence,
    ) -> Result<ResidenceBinding, ResidenceError> {
        let row = self
            .read(&residence.machine_id)?
            .ok_or_else(|| ResidenceError::health_unreachable("never_paired"))?;
        match (row.binding_kind.as_str(), row.pairing_state.as_str()) {
            ("local", "local") => {
                self.require_local_identity()?;
                // The schema permits one local row, so a local row whose id was
                // already ensured through the shared cell is the local binding and
                // needs no second ensure. Any other id (first use, or a row another writer re-keyed
                // since) is ensured again and must match, exactly as before.
                if !self.is_established_local(&row.machine_id) {
                    let local = self.ensure_local()?;
                    if local.machine_id != row.machine_id {
                        return Err(ResidenceError::health_unreachable("invalid_local_binding"));
                    }
                }
                Ok(ResidenceBinding::Local(self.local_binding(row.machine_id)))
            }
            ("remote", "paired") => Ok(ResidenceBinding::PairedRemote(row)),
            ("remote", "never_paired") => Err(ResidenceError::health_unreachable("never_paired")),
            ("remote", "revoked") => Err(ResidenceError::health_unreachable("revoked")),
            ("remote", "remote_not_activated") => {
                Err(ResidenceError::health_unreachable("remote_not_activated"))
            }
            _ => Err(ResidenceError::health_unreachable(
                "invalid_machine_binding",
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;

    use prefrontal_core_store::agent_registry::{ResidenceHarness, ResidenceState};
    use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};

    use super::*;

    fn residence(machine_id: &str) -> AgentResidence {
        AgentResidence {
            machine_id: machine_id.to_owned(),
            harness: ResidenceHarness::OpenCode,
            address_json: "{}".to_owned(),
            epoch: 0,
            state: ResidenceState::Live,
        }
    }

    fn local_id(binding: ResidenceBinding) -> String {
        match binding {
            ResidenceBinding::Local(local) => local.machine_id,
            other => panic!("expected a local binding, got {other:?}"),
        }
    }

    #[test]
    fn local_validation_reuses_the_ensure_and_notices_a_rekey_outside_the_registry() {
        let dir = ScratchDir::new("machine-binding-reuse");
        let db_path = dir.join("store.db").to_string_lossy().to_string();
        let descriptor = dev_descriptor("machine-binding-reuse", db_path);
        let store = Arc::new(
            open_migrated_for_tests(&descriptor)
                .unwrap()
                .with_test_scratch(dir),
        );
        // Mint the local row directly through the store so the shared cell starts
        // empty and the registry's own ensure count starts from nothing.
        let original = store.ensure_local_machine_binding().unwrap().machine_id;
        // The runtime owns one cell for its store and hands it to every registry.
        let established = EstablishedLocalMachine::default();

        let registry = MachineBindingRegistry::new(Arc::clone(&store), "local-identity")
            .with_established_local(Arc::clone(&established));
        for _ in 0..2 {
            let binding = registry.validate_residence(&residence(&original)).unwrap();
            assert_eq!(local_id(binding), original);
        }
        assert_eq!(registry.store_ensures.load(Ordering::Relaxed), 1);

        // A later residence dispatch gets a fresh registry with the same cell,
        // which lets it reuse the earlier ensure.
        let next_dispatch = MachineBindingRegistry::new(Arc::clone(&store), "local-identity")
            .with_established_local(Arc::clone(&established));
        let binding = next_dispatch
            .validate_residence(&residence(&original))
            .unwrap();
        assert_eq!(local_id(binding), original);
        assert_eq!(next_dispatch.store_ensures.load(Ordering::Relaxed), 0);

        // The daemon's rekey bypasses the registry and uses the store's writer.
        let daemon_id = "0123456789abcdef0123456789abcdef";
        store.adopt_daemon_machine_id(daemon_id, 1_000).unwrap();

        // The new id misses the cell, so validation ensures again and accepts it.
        let binding = registry.validate_residence(&residence(daemon_id)).unwrap();
        assert_eq!(local_id(binding), daemon_id);
        assert_eq!(registry.store_ensures.load(Ordering::Relaxed), 2);
        registry.validate_residence(&residence(daemon_id)).unwrap();
        assert_eq!(registry.store_ensures.load(Ordering::Relaxed), 2);

        // The retired id is no longer a binding row and is refused as before.
        let error = registry
            .validate_residence(&residence(&original))
            .unwrap_err();
        assert_eq!(error.reason, "never_paired");
    }

    #[test]
    fn local_validation_still_refuses_a_missing_local_identity() {
        let dir = ScratchDir::new("machine-binding-identity");
        let descriptor = dev_descriptor(
            "machine-binding-identity",
            dir.join("store.db").to_string_lossy(),
        );
        let store = Arc::new(
            open_migrated_for_tests(&descriptor)
                .unwrap()
                .with_test_scratch(dir),
        );
        let established = EstablishedLocalMachine::default();
        let local = MachineBindingRegistry::new(Arc::clone(&store), "local-identity")
            .with_established_local(Arc::clone(&established))
            .ensure_local()
            .unwrap()
            .machine_id;

        // An id already in the shared cell must not bypass the identity check.
        let error = MachineBindingRegistry::new(store, " ")
            .with_established_local(established)
            .validate_residence(&residence(&local))
            .unwrap_err();
        assert_eq!(error.reason, "local_identity_missing");
    }
}

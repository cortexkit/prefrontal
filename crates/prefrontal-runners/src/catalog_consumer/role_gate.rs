use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use serde_json::json;
use tokio::time::{timeout_at, Instant};

use super::CatalogConsumer;
use crate::catalog_generation::{CatalogPin, PackageKind};
use crate::catalog_install::{InstallRoleReadState, InstalledRoles};
use crate::catalog_package_persona::{cached_persona_body, cached_role_package};
use crate::persona::role::contract::workers::WorkerContract;
use crate::persona::role::launch::{
    self, CatalogRoleLaunch, WorkerRoleChoice, WorkerRoleSelection, WorkerRoleSource,
};
use crate::persona::wire::WireError;

pub const LOAD_BUDGET: Duration = Duration::from_secs(10);
const RETRY_AFTER_MS: u64 = 5000;
const READ_FAILED_RETRY_AFTER_MS: u64 = 60_000;
const INSTALL_UNREAD: &str = "This computer's installed worker roles haven't been read yet, so prefrontal can't tell which role this worker uses. Retry in a few seconds.";
const PERSONA_UNREAD: &str =
    "This Fonso's persona hasn't been read yet, so prefrontal can't tell which worker roles it chose. Retry in a few seconds.";
pub const CATALOG_ROLES_UNAVAILABLE: &str = "catalog_roles_unavailable";
pub const CATALOG_ROLE_INVALID: &str = "catalog_role_invalid";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum PersonaRoleReadState {
    #[default]
    Unattempted,
    Read,
    Failed,
}

impl CatalogConsumer {
    /// Nonblocking install status. Ready includes an authoritative empty install target.
    pub fn install_role_read_state(&self) -> InstallRoleReadState {
        self.install_roles.read_state()
    }

    /// Nonblocking status of the named agent's last persona closure read.
    pub fn persona_role_read_state(&self, agent: &str) -> PersonaRoleReadState {
        if self.persona_effective_role_delegates(agent).is_some() {
            PersonaRoleReadState::Read
        } else {
            PersonaRoleReadState::Unattempted
        }
    }

    /// Effective delegates of the configured persona in the published install
    /// projection. An empty map means no delegates; `None` means material is
    /// unavailable. A failed refresh does not discard an existing projection.
    pub fn persona_effective_role_delegates(
        &self,
        agent: &str,
    ) -> Option<Arc<BTreeMap<String, CatalogPin>>> {
        let Some(store) = self.install_roles.store() else {
            return Some(Arc::new(BTreeMap::new()));
        };
        if store.catalog_hire_persona(agent).ok()?.is_some() {
            return None;
        }
        let mut delegates = BTreeMap::new();
        let row = store.agent_configuration(agent).ok()?;
        if let Some(row) = row.filter(|row| !row.autonomy_only && row.persona_id.starts_with('@')) {
            if !store.agent_has_local_persona(agent).ok()? {
                let installed = self.installed_packages();
                let Some(material) = installed.persona(&row.persona_id) else {
                    // Without an install number the package isn't installed here any more, and
                    // the Fonso goes on without it. Its workers then use this computer's roles.
                    return row
                        .persona_incarnation
                        .is_none()
                        .then(|| Arc::new(delegates));
                };
                let revision = material.revision().payload.catalog_pin.as_ref()?;
                for layer in revision.chain.iter().chain(std::iter::once(&revision.head)) {
                    let pin = installed.cache_pins().iter().find(|pin| {
                        pin.name == layer.name && pin.archive_sha256 == layer.archive_sha256
                    })?;
                    // A worker role can contribute templates to a persona's
                    // chain, but only persona layers declare worker delegates.
                    if pin.kind != PackageKind::Persona {
                        continue;
                    }
                    let body = cached_persona_body(pin, &self.cache).ok()?;
                    for (contract, name) in body["delegates_to"].as_object().into_iter().flatten() {
                        if let Some(role) = name.as_str().and_then(|name| {
                            installed
                                .cache_pins()
                                .iter()
                                .find(|pin| pin.kind == PackageKind::Role && pin.name == name)
                        }) {
                            delegates.insert(contract.clone(), role.clone());
                        } else {
                            delegates.remove(contract);
                        }
                    }
                }
            }
        }
        Some(Arc::new(delegates))
    }

    /// Admission for a replaceable contract only. This observes existing refreshes;
    /// it does not start catalog reads or activate a persona itself.
    pub async fn wait_for_worker_roles(
        &self,
        contract: &WorkerContract,
        agent: Option<&str>,
    ) -> Result<Arc<InstalledRoles>, WireError> {
        self.wait_for_worker_roles_until(contract, agent, None, Instant::now() + LOAD_BUDGET)
            .await
    }

    pub async fn wait_for_worker_roles_until(
        &self,
        contract: &WorkerContract,
        agent: Option<&str>,
        recorded_agent: Option<&str>,
        deadline: Instant,
    ) -> Result<Arc<InstalledRoles>, WireError> {
        timeout_at(deadline, self.install_roles.wait_ready())
            .await
            .map_err(|_| install_roles_unreadable(&self.install_roles.read_state()))?;
        let mut changes = self.install_selection_changes();
        for agent in agent
            .into_iter()
            .chain(recorded_agent.filter(|id| Some(*id) != agent))
        {
            while self.persona_effective_role_delegates(agent).is_none() {
                timeout_at(deadline, changes.changed())
                    .await
                    .ok()
                    .and_then(Result::ok)
                    .ok_or_else(|| unavailable(PERSONA_UNREAD))?;
            }
        }

        // The install target can publish again while a launch waits for the persona.
        let snapshot = self.installed_roles();
        require_valid_role(&snapshot, contract)?;
        Ok(snapshot)
    }

    /// Resolve against the supplied, already-admitted installed-role snapshot and
    /// the named Alfonso's authoritative effective delegates. Never waits.
    pub fn select_worker_role(
        &self,
        contract: &'static WorkerContract,
        installed: &InstalledRoles,
        agent: Option<&str>,
        frozen: Option<&WorkerRoleChoice>,
    ) -> Result<WorkerRoleSelection, WireError> {
        require_valid_role(installed, contract)?;
        let delegates = agent
            .map(|agent| {
                self.persona_effective_role_delegates(agent)
                    .ok_or_else(|| unavailable(PERSONA_UNREAD))
            })
            .transpose()?;
        let persona = agent.zip(delegates.as_ref().and_then(|pins| pins.get(contract.id)));
        let recorded_agent = frozen
            .filter(|choice| choice.source == WorkerRoleSource::Persona)
            .and_then(|choice| choice.agent_id.as_deref());
        // A different agent can continue a worker. Check the delegate of its
        // original launching agent before considering the current launcher's.
        let recorded_delegates = match recorded_agent {
            Some(recorded) if agent == Some(recorded) => delegates.clone(),
            Some(recorded) => Some(
                self.persona_effective_role_delegates(recorded)
                    .ok_or_else(|| unavailable(PERSONA_UNREAD))?,
            ),
            None => None,
        };
        let recorded_persona = recorded_agent.zip(
            recorded_delegates
                .as_ref()
                .and_then(|pins| pins.get(contract.id)),
        );
        Ok(launch::select(
            contract,
            persona,
            installed.role(contract.id),
            frozen,
            recorded_persona,
        ))
    }

    /// Load the selected catalog role, if any, from its verified cache objects.
    /// A catalog failure is a refusal, never a request to try the built-in.
    pub fn catalog_role_launch(
        &self,
        selection: &WorkerRoleSelection,
    ) -> Result<Option<CatalogRoleLaunch>, WireError> {
        let Some(pin) = &selection.pin else {
            return Ok(None);
        };
        let role = cached_role_package(pin, &self.cache)
            .map_err(|error| launch::template_invalid(pin, &error.code))?;
        if role.contract().map(|contract| contract.id) != Some(selection.contract.id) {
            return Err(launch::template_invalid(pin, "role_contract_mismatch"));
        }
        let (capabilities, prompt) = role
            .into_launch_source()
            .map_err(|error| launch::template_invalid(pin, error.code()))?;
        Ok(Some(CatalogRoleLaunch::new(
            selection,
            pin.clone(),
            capabilities,
            prompt,
        )))
    }

    /// Fetch the exact source already admitted for this execution. A replaced
    /// or unread source is not permission to change what an existing execution runs.
    pub(crate) fn admitted_catalog_role(
        &self,
        contract: &'static WorkerContract,
        recorded: &WorkerRoleChoice,
    ) -> Result<CatalogRoleLaunch, WireError> {
        let installed = self
            .install_roles
            .ready_snapshot()
            .ok_or_else(install_roles_unread)?;
        let selection = self.select_worker_role(
            contract,
            &installed,
            recorded.agent_id.as_deref(),
            Some(recorded),
        )?;
        if selection.reselected {
            return Err(launch::choice_template_invalid(
                recorded,
                "role_source_changed",
            ));
        }
        self.catalog_role_launch(&selection)?
            .ok_or_else(|| launch::choice_template_invalid(recorded, "role_source_missing"))
    }
}

fn require_valid_role(
    snapshot: &InstalledRoles,
    contract: &WorkerContract,
) -> Result<(), WireError> {
    if let Some((pin, rule)) = snapshot.invalid_role(contract.id) {
        return Err(WireError::new(
            CATALOG_ROLE_INVALID,
            format!(
                "The worker role {}@{} installed on this computer fails prefrontal's check ({rule}), so no worker of this kind starts with it. Install a version that passes, or remove it to use the built-in role.",
                pin.name, pin.version
            ),
        )
        .with_details(json!({"package": pin.name, "version": pin.version, "rule": rule})));
    }
    Ok(())
}

pub fn install_roles_unread() -> WireError {
    unavailable(INSTALL_UNREAD)
}

/// Like [`install_roles_unread`], but names a failed read: a caller's retry
/// won't help until prefrontal's own retries reach Entorhinal, so "a few
/// seconds" would mislead.
fn install_roles_unreadable(state: &InstallRoleReadState) -> WireError {
    let InstallRoleReadState::Failed(error) = state else {
        return install_roles_unread();
    };
    WireError::new(
        CATALOG_ROLES_UNAVAILABLE,
        format!(
            "Prefrontal can't read this computer's installed worker roles from Entorhinal ({}), so it can't tell which role this worker uses. Prefrontal keeps retrying that read by itself; calling again won't help until it works. If this lasts more than a few minutes, tell the person.",
            error.code
        ),
    )
    .retryable()
    .with_details(json!({"retry_after_ms": READ_FAILED_RETRY_AFTER_MS, "read_error": error.code}))
}

fn unavailable(message: &'static str) -> WireError {
    WireError::new(CATALOG_ROLES_UNAVAILABLE, message)
        .retryable()
        .with_details(json!({"retry_after_ms": RETRY_AFTER_MS}))
}

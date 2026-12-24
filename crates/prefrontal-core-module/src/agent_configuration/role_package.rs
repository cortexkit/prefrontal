//! Which persona package serves a Fonso, for the description of its session.

use prefrontal_base::session_description::{HeadPackage, RolePackage};
use prefrontal_core_store::CoreStoreError;

use super::{persona, ManagerRuntime};

impl ManagerRuntime {
    /// The persona package a Fonso's plan is composed from, and its version.
    pub fn head_role_package(&self, agent_id: &str) -> Result<HeadPackage, CoreStoreError> {
        let store = &self.store;
        let Some(agent) = store
            .get_agent_row(agent_id)
            .map_err(|error| CoreStoreError::new(error.to_string()))?
        else {
            return Ok(HeadPackage::Known(RolePackage::default()));
        };
        let stored = store.agent_configuration(agent_id)?;
        let installed = self.installed_packages();
        let configured = match persona::configured(store, &agent, &installed, stored.as_ref()) {
            Ok(configured) => configured,
            Err(error) => {
                tracing::warn!(agent_id, code = %error.code, "a session is described without its persona's package");
                return Ok(HeadPackage::Known(RolePackage::default()));
            }
        };
        let package = RolePackage {
            name: Some(configured.persona.id),
            version: configured.persona.version,
        };
        // Before the first read of the installed packages is applied, every
        // catalog persona looks as if it had no version.
        if configured.source == persona::Source::Unready && !store.catalog_has_applied_read() {
            return Ok(HeadPackage::NotReady(package));
        }
        Ok(HeadPackage::Known(package))
    }
}

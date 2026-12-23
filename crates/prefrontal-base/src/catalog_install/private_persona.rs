use prefrontal_core_store::local_persona::{LocalPersona, LocalPersonaRow};
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::json;
use subc_protocol::ErrorBody;

use super::InstalledPackages;
use crate::persona::private::verify_dependencies;

impl InstalledPackages {
    /// Resolve a stored digest against this installed snapshot. A writer that
    /// resolves the row inside its own store transaction instead calls
    /// `verify_dependencies` on the package it read there.
    pub fn checked_private_persona(
        &self,
        store: &AlfonsoCoreStore,
        digest: &str,
        expected_name: Option<&str>,
    ) -> Result<(LocalPersonaRow, LocalPersona), ErrorBody> {
        let missing = || {
            ErrorBody::new(
                "private_persona_missing",
                "That version of the private persona isn't on this computer.",
            )
            .with_detail(json!({"digest":digest}))
        };
        let row = store
            .private_persona(digest)
            .map_err(|error| {
                tracing::warn!(%error, "could not read private persona");
                ErrorBody::new(
                    "store_error",
                    "Couldn't read the private persona from this computer's store. Try again.",
                )
            })?
            .ok_or_else(missing)?;
        let package = row
            .bytes
            .checked_package()
            .filter(|package| {
                !package.extends_retired_head()
                    && expected_name.is_none_or(|name| package.name == name)
            })
            .ok_or_else(missing)?;
        verify_dependencies(&package, self)?;
        Ok((row, package))
    }
}

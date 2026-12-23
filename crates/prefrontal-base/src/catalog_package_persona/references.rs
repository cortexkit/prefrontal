use super::package::{verified_role_package, VerifiedRole};
use crate::catalog_generation::{CatalogPin, CatalogRefusal};
use std::collections::BTreeMap;

#[derive(Default)]
pub(super) struct References {
    pub(super) roles: BTreeMap<String, VerifiedRole>,
}

impl References {
    pub(super) fn add(
        &mut self,
        pin: &CatalogPin,
        manifest: &[u8],
        archive: &[u8],
    ) -> Result<(), CatalogRefusal> {
        let (role, _) = verified_role_package(pin, manifest, archive)?;
        self.roles.insert(pin.name.clone(), role);
        Ok(())
    }
}

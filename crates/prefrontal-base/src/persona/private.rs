//! On-device authoring and verification of self-contained private personas.

pub use crate::catalog_package_persona::private::{
    base_updates, compile, embedded_package_name, prepare, read_catalog_layer,
    resolved_dependencies, verify_dependencies, AuthoredLayer, BaseUpdate, CatalogLayer, Draft,
    GitHubSkill, OptionProvenance, ResolvedDependencies,
};
pub use crate::catalog_package_persona::validate_release_manifest;

pub fn revision(
    package: &prefrontal_core_store::local_persona::LocalPersona,
) -> Result<super::PreparedSourceRevision, subc_protocol::ErrorBody> {
    crate::catalog_package_persona::local::revision(package)
}

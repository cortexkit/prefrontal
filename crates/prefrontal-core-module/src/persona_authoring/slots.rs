use prefrontal_base::{catalog_install::InstalledPackages, persona::quick_session};
use prefrontal_core_store::local_persona::LocalPersona;
use subc_protocol::ErrorBody;

pub(crate) fn check_private_slot(
    package: &LocalPersona,
    installed: &InstalledPackages,
) -> Result<(), ErrorBody> {
    quick_session::checked_private_revision(package, installed).map(|_| ())
}

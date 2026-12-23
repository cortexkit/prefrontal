//! A persona that a person built on an installed persona takes over that
//! persona's updates.
//!
//! A stored version holds the composed instructions of its whole chain, so an
//! update of a base changes nothing in it. This compiles the person's unchanged
//! text again with the updated base and saves the result as the next version.

use std::collections::BTreeSet;
use std::time::Duration;

use prefrontal_base::catalog_blob::BlobCache;
use prefrontal_base::catalog_install::InstalledPackages;
use prefrontal_base::persona::private::{self, BaseUpdate};
use prefrontal_core_store::local_persona::{
    AuthoringRefusal, LocalPersona, LocalPersonaRow, PrivatePersonaUsers, Renewal, SavedLayer,
};
use prefrontal_core_store::CoreStoreError;
use serde_json::{json, Value};
use subc_protocol::ErrorBody;

use super::{authoring_error, checked_package, layer};
use crate::manager_runtime::ManagerRuntime;

#[cfg(test)]
mod tests;

/// How long a renewal waits that can't be saved yet. A move between computers
/// takes minutes, and nothing announces its end here.
pub(crate) const RENEWAL_RETRY: Duration = Duration::from_secs(30);

/// What the passes of one run remember.
#[derive(Default)]
pub(crate) struct RenewalPass {
    /// Versions whose refusal was logged, so that later passes don't repeat it.
    logged: BTreeSet<String>,
}

#[derive(Default)]
pub(crate) struct RenewalOutcome {
    pub(crate) saved: bool,
    /// A persona has to be tried again although no package changes.
    pub(crate) retry: bool,
}

/// What the installed updates mean for one version of a person's persona.
enum Outlook {
    /// Nothing to take over.
    Current,
    /// The list of installed automations isn't read yet, so nothing is known.
    /// Its first read starts another pass, so this needs no timed retry.
    Unread,
    Renewable(Box<SavedLayer>),
    /// The person has to edit the persona before it can take the update.
    NeedsEdit {
        update: BaseUpdate,
        reason: String,
    },
    /// It can't take the update, and an edit in the app would be refused too.
    Stuck {
        update: BaseUpdate,
        reason: String,
    },
}

fn outlook(
    row: &LocalPersonaRow,
    users: &PrivatePersonaUsers,
    package: &LocalPersona,
    installed: &InstalledPackages,
    cache: &BlobCache,
) -> Result<Outlook, ErrorBody> {
    // A person can keep a Fonso or a slot on an older version on purpose.
    if !row.latest {
        return Ok(Outlook::Current);
    }
    let mut updates = private::base_updates(package, installed)?;
    if updates.is_empty() {
        return Ok(Outlook::Current);
    }
    let major = updates.iter().position(|update| !update.compatible);
    let update = updates.swap_remove(major.unwrap_or(0));
    // The editor can't save every persona that was composed in a hire, for
    // example one with a built-in flow. Asking for an edit wouldn't help there.
    let composed = private::resolved_dependencies(package)?.is_none();
    if major.is_some() && !composed {
        return Ok(Outlook::NeedsEdit {
            update,
            reason: MAJOR_VERSION.into(),
        });
    }
    let slots: Vec<_> = users
        .slots
        .iter()
        .filter(|used| used.version == row.version)
        .map(|used| used.slot)
        .collect();
    let compiled = layer::stored_layer(package.clone())
        .and_then(|layer| layer::compile(&layer, installed, cache))
        .and_then(|saved| {
            if saved.slot_eligible || slots.is_empty() {
                Ok(saved)
            } else {
                Err(authoring_error(AuthoringRefusal::SlotIneligible(slots)))
            }
        });
    Ok(match compiled {
        Err(error) if error.code == "catalog_read_pending" => Outlook::Unread,
        Err(error) if composed => Outlook::Stuck {
            update,
            reason: error.code,
        },
        Err(error) => Outlook::NeedsEdit {
            update,
            reason: error.code,
        },
        Ok(_) if major.is_some() => Outlook::NeedsEdit {
            update,
            reason: MAJOR_VERSION.into(),
        },
        Ok(saved) => Outlook::Renewable(Box::new(saved)),
    })
}

const MAJOR_VERSION: &str = "major_version";

/// The update of a base that waits until the person edits this version.
pub(super) fn waiting_update(
    row: &LocalPersonaRow,
    users: &PrivatePersonaUsers,
    package: &LocalPersona,
    installed: &InstalledPackages,
    cache: &BlobCache,
) -> Option<Value> {
    // A version that can't be checked must not take the whole list away. The
    // pass logs it.
    match outlook(row, users, package, installed, cache).ok()? {
        Outlook::NeedsEdit { update, reason } => Some(json!({"package":update.package,
            "from":update.from, "to":update.to, "reason":reason})),
        _ => None,
    }
}

impl ManagerRuntime {
    /// Save a new version of each private persona whose base got a compatible
    /// update. A pass without a change only reads the stored personas.
    pub(crate) fn renew_private_personas(&self, pass: &mut RenewalPass) -> RenewalOutcome {
        let mut outcome = RenewalOutcome::default();
        let rows = match self.store.private_personas_with_users() {
            Ok(rows) => rows,
            Err(error) => {
                tracing::warn!(%error, "could not read private personas to take over updates");
                outcome.retry = true;
                return outcome;
            }
        };
        let installed = self.installed_packages();
        let cache = BlobCache::for_database(&self.core_ctx.sqlite_path);
        for (row, users) in &rows {
            let outlook = checked_package(row)
                .and_then(|package| outlook(row, users, &package, &installed, &cache));
            match outlook {
                Ok(Outlook::Current | Outlook::Unread | Outlook::NeedsEdit { .. }) => {}
                Ok(Outlook::Renewable(saved)) => {
                    match self.store.renew_private_persona(&row.bytes.digest, *saved) {
                        Ok(Renewal::Saved) => outcome.saved = true,
                        Ok(Renewal::InMove) => outcome.retry = true,
                        Ok(Renewal::Refused) => {}
                        Err(error) => {
                            outcome.retry = true;
                            log_store_error(row, &error);
                        }
                    }
                }
                Ok(Outlook::Stuck { update, reason }) => {
                    if pass.logged.insert(row.bytes.digest.clone()) {
                        tracing::warn!(
                            persona = row.name,
                            version = row.version,
                            package = update.package,
                            code = reason,
                            "a composed persona can't take over an update of its base"
                        );
                    }
                }
                Err(error) => {
                    if pass.logged.insert(row.bytes.digest.clone()) {
                        tracing::warn!(
                            persona = row.name,
                            version = row.version,
                            code = error.code,
                            "could not check a private persona for updates of its base"
                        );
                    }
                }
            }
        }
        outcome
    }
}

fn log_store_error(row: &LocalPersonaRow, error: &CoreStoreError) {
    tracing::warn!(persona = row.name, %error, "could not save an update of a private persona");
}

//! Which parts for version 3 alerts the vault and Connected Devices announce.
//!
//! Version 3 also needs a secret that the phone and the vault share. Only a
//! vault that announces [`VAULT_SECRETS`] knows such secrets, and only a
//! Connected Devices that announces [`SUBMIT_V3`] accepts the envelope.

use std::path::PathBuf;
use std::sync::Mutex;
use std::time::Duration;

use subc_control::{CatalogEntry, CatalogState};

use crate::callosum_consumer::CALLOSUM_MODULE_ID;
use crate::catalog_follower::{shared_daemon_catalog_consumer, CatalogSlot};
use crate::push_sender::PushFuture;
use crate::scope_record::CLAUSTRUM as VAULT_MODULE_ID;

/// The vault lists this computer's sender keys, makes and retires them, and
/// seals with a phone's secret.
pub const VAULT_SECRETS: &str = "push-psk/v1";
/// Connected Devices accepts an alert in version 3.
///
/// This build looks for a name that nobody announces, so it goes on sealing in
/// version 2. It is only the way back for the first version 3 alerts.
pub const SUBMIT_V3: &str = "push-seal/v3-switched-off";

/// The module list comes from memory; only the first read asks the daemon.
const CATALOG_BUDGET: Duration = Duration::from_secs(3);

/// What each module last announced while it ran, `None` before one was seen
/// running.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Announced {
    pub vault_secrets: Option<bool>,
    pub submit_v3: Option<bool>,
}

impl Announced {
    /// Both modules are known and older than version 3.
    pub const NEITHER: Self = Self {
        vault_secrets: Some(false),
        submit_v3: Some(false),
    };

    /// Whether both announcements are there.
    pub fn both(self) -> bool {
        self.vault_secrets == Some(true) && self.submit_v3 == Some(true)
    }

    /// Take in what the running modules announce now. A module that isn't
    /// running keeps its last answer: while it restarts nobody can say that it
    /// has become an older one, and reading it that way would hide keys from a
    /// phone and seal in version 2.
    pub fn note(&mut self, modules: &[CatalogEntry]) {
        for (module, capability, answer) in [
            (VAULT_MODULE_ID, VAULT_SECRETS, &mut self.vault_secrets),
            (CALLOSUM_MODULE_ID, SUBMIT_V3, &mut self.submit_v3),
        ] {
            let running = modules.iter().find(|entry| {
                entry.module_id == module
                    // A daemon that sends no state lists running modules only.
                    && matches!(entry.state, None | Some(CatalogState::Running))
            });
            if let Some(entry) = running {
                *answer = Some(entry.capabilities.as_ref().is_some_and(|capabilities| {
                    capabilities.provides.iter().any(|name| name == capability)
                }));
            }
        }
    }
}

pub trait PushAnnouncements: Send + Sync {
    fn read(&self) -> PushFuture<'_, Announced>;
}

/// An answer that never changes.
impl PushAnnouncements for Announced {
    fn read(&self) -> PushFuture<'_, Announced> {
        Box::pin(std::future::ready(*self))
    }
}

/// The production answer, from the catalog that the whole process follows.
pub struct CatalogAnnouncements {
    connection_file: PathBuf,
    catalog: CatalogSlot,
    last: Mutex<Announced>,
}

impl CatalogAnnouncements {
    pub fn new(connection_file: PathBuf, catalog: CatalogSlot) -> Self {
        Self {
            connection_file,
            catalog,
            last: Mutex::default(),
        }
    }
}

impl PushAnnouncements for CatalogAnnouncements {
    fn read(&self) -> PushFuture<'_, Announced> {
        Box::pin(async move {
            let catalog = tokio::time::timeout(CATALOG_BUDGET, async {
                let consumer = shared_daemon_catalog_consumer(&self.connection_file, &self.catalog)
                    .await
                    .ok()?;
                consumer.catalog_list().await.ok()
            })
            .await;
            let mut last = self.last.lock().expect("push announcements poisoned");
            if let Ok(Some(catalog)) = catalog {
                last.note(&catalog.modules);
            }
            *last
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(module: &str, state: Option<CatalogState>, provides: &[&str]) -> CatalogEntry {
        let mut entry = CatalogEntry::new(module, vec![], vec![]);
        entry.state = state;
        entry.capabilities = serde_json::from_value(serde_json::json!({
            "provides": provides,
        }))
        .unwrap();
        entry
    }

    #[test]
    fn only_a_running_module_changes_what_it_last_announced() {
        use CatalogState::{Restarting, Running, Stopped};
        let mut announced = Announced::default();
        let mut see = |vault: Option<(Option<CatalogState>, &[&str])>,
                       devices: Option<(Option<CatalogState>, &[&str])>| {
            let modules: Vec<_> = vault
                .map(|(state, provides)| entry("claustrum", state, provides))
                .into_iter()
                .chain(devices.map(|(state, provides)| entry("callosum", state, provides)))
                .collect();
            announced.note(&modules);
            (announced.vault_secrets, announced.submit_v3)
        };

        // Nothing is known before a running module was seen.
        assert_eq!(see(None, Some((Some(Restarting), &[]))), (None, None));
        assert_eq!(
            see(
                Some((Some(Running), &["other/v1", VAULT_SECRETS])),
                Some((None, &[SUBMIT_V3]))
            ),
            (Some(true), Some(true))
        );
        // A module that restarts, stops or is missing keeps its last answer.
        assert_eq!(
            see(Some((Some(Restarting), &[])), Some((Some(Stopped), &[]))),
            (Some(true), Some(true))
        );
        assert_eq!(see(None, None), (Some(true), Some(true)));
        // An older module put back counts at once, for itself only.
        assert_eq!(
            see(Some((Some(Running), &["other/v1"])), None),
            (Some(false), Some(true))
        );
        assert_eq!(
            see(None, Some((Some(Running), &[VAULT_SECRETS]))),
            (Some(false), Some(false))
        );
    }
}

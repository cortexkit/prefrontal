//! A registered process that cannot serve its databases until the next start.

use std::path::{Path, PathBuf};

use cortexkit_restore::run::{HereReply, HereSinceRequest};
use cortexkit_store_types::{StorageBackend, StorageDescriptor};
use prefrontal_core_module::health_report::HealthAssessment;
use prefrontal_core_store::startup_damage::{Database, StartupDamage};
use serde_json::json;
use subc_client_rs::{HandlerOutcome, HealthReport, HealthStatus, ModuleHandle};

use crate::{CoreHandler, ModuleError, SharedStore};

#[derive(Debug)]
pub(super) struct DamagedStartup {
    damage: StartupDamage,
    path: PathBuf,
}

impl DamagedStartup {
    pub(super) fn from_open(
        descriptor: &StorageDescriptor,
        damage: Option<StartupDamage>,
        otherwise: impl FnOnce() -> ModuleError,
    ) -> ModuleError {
        match (&descriptor.backend, damage) {
            (StorageBackend::Sqlite { path }, Some(damage)) => Self::error(Path::new(path), damage),
            _ => otherwise(),
        }
    }

    pub(super) fn error(store: &Path, damage: StartupDamage) -> ModuleError {
        let path = match damage.database {
            Database::Store => store.to_path_buf(),
            Database::Archive => store.with_file_name("archive.db"),
        };
        ModuleError::DamagedStartup(Self { damage, path })
    }

    pub(super) fn summary(&self) -> &'static str {
        match self.damage.database {
            Database::Store => "Fonsos, questions and boards can't be opened, because the database of Agent Coordination is damaged. Run `ck doctor` to see what can be done.",
            Database::Archive => "Fonsos, questions and boards can't be opened, because the archive file of Agent Coordination is damaged. Run `ck doctor` to see what can be done.",
        }
    }

    pub(super) fn health(&self) -> HealthAssessment {
        let mut assessment = HealthAssessment::from(HealthReport {
            status: HealthStatus::Failing,
            detail: None,
            metrics: None,
            summary: Some(self.summary().into()),
        });
        // `ck health`, `ck doctor` and the apps word the cause. Without one they only say
        // that Agent Coordination isn't working, and the person never hears of the database.
        assessment
            .causes
            .push(prefrontal_core::causes::health::own_store_damaged());
        assessment
    }

    pub(super) fn answer(&self, body: &[u8]) -> HandlerOutcome {
        #[derive(serde::Deserialize)]
        struct Request {
            method: String,
        }
        // `ck restore` asks this before it replaces the data here. A refusal would stop
        // the restore of every part, and with it the way out of this damage.
        let asked = serde_json::from_slice::<Request>(body);
        if asked.is_ok_and(|request| {
            [HereReply::METHOD, HereSinceRequest::METHOD].contains(&request.method.as_str())
        }) {
            let here = prefrontal_core_module::restore::HereNow::Unreadable;
            return crate::result_outcome(json!(HereReply::rows(here.rows())));
        }
        self.refusal()
    }

    fn refusal(&self) -> HandlerOutcome {
        HandlerOutcome::ErrorWithDetail {
            code: "store_damaged".into(),
            message: self.summary().into(),
            detail: json!({"retryable": false}),
        }
    }

    pub(super) fn log(&self) {
        let sqlite_code = self.damage.sqlite_code.map_or_else(
            || "SQLITE_CORRUPT or SQLITE_NOTADB".to_owned(),
            |code| code.to_string(),
        );
        tracing::error!(path = %self.path.display(), %sqlite_code, "this database is damaged, so the start stopped here; nothing was changed in it");
    }
}

pub(super) fn is_swap_candidate() -> bool {
    // The supervisor sets this only on a candidate launched alongside an incumbent.
    std::env::var_os("SUBC_SPAWN_ROLE").is_some_and(|role| role == "swap_candidate")
}

#[cfg(not(test))]
pub(super) fn start_boot_files() {
    if let Err(error) = prefrontal_core_module::daemon_log::install() {
        eprintln!(
            "[{}] daemon log unavailable: {error}",
            crate::PREFRONTAL_MODULE_ID
        );
    }
    prefrontal_core_module::engram_catalog::write_startup_catalog();
}

impl CoreHandler {
    /// Take requests only to refuse them. A module that stays "not ready" isn't asked
    /// at all: the daemon tells every caller to try again, and they do without end.
    pub(super) fn refuse_for_damage(&self, damage: DamagedStartup, handle: &ModuleHandle) {
        self.inner.startup_damage.get_or_init(|| {
            damage.log();
            damage
        });
        self.declare_ready(handle);
    }
}

pub(super) fn open_read_only(descriptor: &StorageDescriptor) -> Result<SharedStore, ModuleError> {
    prefrontal_core_store::AlfonsoCoreStore::open_read_only(descriptor)
        .map(std::sync::Arc::new)
        .map_err(|error| {
            DamagedStartup::from_open(descriptor, error.startup_damage(), || {
                ModuleError::Message(format!("open prefrontal-core store read-only: {error}"))
            })
        })
}

//! The daemon names a module's store folder after its module id, so the
//! rename from `prefrontal-core` to `prefrontal` moves the store to a new
//! folder. Moving the data is an operator step in the rename window. When
//! that step is missed, the daemon hands this binary an empty folder, and
//! opening it would create a new, empty store beside the real one. Refuse
//! instead, and name the move that is missing.

use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use cortexkit_store_types::{StorageBackend, StorageDescriptor};
use prefrontal_core_store::{open_obstacle::OpenObstacle, AlfonsoCoreStore};

static SERVED_CORTEXKIT_FOLDER: OnceLock<PathBuf> = OnceLock::new();

/// The CortexKit data folder this process serves its store from. The daemon's
/// `storage.data_home` setting can place it where no environment variable points.
pub(crate) fn served_cortexkit_folder() -> Option<&'static Path> {
    SERVED_CORTEXKIT_FOLDER.get().map(PathBuf::as_path)
}

/// The daemon stores each module under `<data home>/cortexkit/<module id>/`.
fn cortexkit_folder_of(store: &Path) -> Option<&Path> {
    store
        .parent()?
        .parent()
        .filter(|folder| folder.file_name().is_some_and(|name| name == "cortexkit"))
}

/// Why the store at the module's own path couldn't be opened.
#[derive(Debug)]
pub struct OpenFailure {
    pub message: String,
    /// Set when the reason lies outside the store and can pass by itself.
    pub obstacle: Option<OpenObstacle>,
    pub damage: Option<prefrontal_core_store::startup_damage::StartupDamage>,
}

/// Open the production store, unless the store from before the rename is
/// still in its old folder and the new folder holds none.
pub fn open_cut_release(
    descriptor: &StorageDescriptor,
    program_version: &str,
) -> Result<AlfonsoCoreStore, OpenFailure> {
    if let StorageBackend::Sqlite { path } = &descriptor.backend {
        let store = Path::new(path);
        if let Some(legacy) = unmoved_legacy_store(store) {
            return Err(OpenFailure {
                message: unmoved_message(store, &legacy),
                obstacle: None,
                damage: None,
            });
        }
        if let Some(folder) = cortexkit_folder_of(store) {
            let _ = SERVED_CORTEXKIT_FOLDER.set(folder.to_path_buf());
        }
    }
    AlfonsoCoreStore::open_cut_release_for_program(descriptor, Some(program_version)).map_err(
        |error| OpenFailure {
            obstacle: error.open_obstacle(),
            damage: error.startup_damage(),
            message: error.to_string(),
        },
    )
}

/// The old store this binary would leave behind, if `store` is missing from
/// the renamed folder while the old folder still has one.
fn unmoved_legacy_store(store: &Path) -> Option<PathBuf> {
    if store.exists() {
        return None;
    }
    let folder = store.parent()?;
    if folder.file_name()? != prefrontal_core::MODULE_ID {
        return None;
    }
    let legacy = folder
        .parent()?
        .join(prefrontal_core::LEGACY_MODULE_ID)
        .join(store.file_name()?);
    legacy.exists().then_some(legacy)
}

fn unmoved_message(store: &Path, legacy: &Path) -> String {
    let new_folder = store.parent().unwrap_or(store);
    let old_folder = legacy.parent().unwrap_or(legacy);
    format!(
        "data_folder_not_moved: the store is still in {}, the folder used before the module \
         rename, and {} has none. Stop the module, move {} to {}, then start it again. \
         Starting here would create an empty store.",
        old_folder.display(),
        new_folder.display(),
        old_folder.display(),
        new_folder.display(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn layout(legacy_store: bool, new_store: bool) -> (tempfile::TempDir, PathBuf) {
        let home = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
        let legacy = home.path().join(prefrontal_core::LEGACY_MODULE_ID);
        let current = home.path().join(prefrontal_core::MODULE_ID);
        std::fs::create_dir_all(&legacy).unwrap();
        std::fs::create_dir_all(&current).unwrap();
        if legacy_store {
            std::fs::write(legacy.join("store.db"), b"").unwrap();
        }
        if new_store {
            std::fs::write(current.join("store.db"), b"").unwrap();
        }
        (home, current.join("store.db"))
    }

    #[test]
    fn refuses_while_the_old_folder_still_holds_the_store() {
        let (_home, store) = layout(true, false);
        let legacy = unmoved_legacy_store(&store).expect("unmoved store");
        let message = unmoved_message(&store, &legacy);
        assert!(message.starts_with("data_folder_not_moved:"), "{message}");
        assert!(
            message.contains(prefrontal_core::LEGACY_MODULE_ID),
            "{message}"
        );
    }

    #[test]
    fn opens_once_the_store_is_in_the_renamed_folder() {
        let (_home, store) = layout(true, true);
        assert_eq!(unmoved_legacy_store(&store), None);
    }

    #[test]
    fn a_fresh_install_with_no_old_store_starts() {
        let (_home, store) = layout(false, false);
        assert_eq!(unmoved_legacy_store(&store), None);
    }

    #[test]
    fn ignores_folders_not_named_for_this_module() {
        let home = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
        let legacy = home.path().join(prefrontal_core::LEGACY_MODULE_ID);
        std::fs::create_dir_all(&legacy).unwrap();
        std::fs::write(legacy.join("store.db"), b"").unwrap();
        let elsewhere = home.path().join("scratch").join("store.db");
        assert_eq!(unmoved_legacy_store(&elsewhere), None);
    }
}

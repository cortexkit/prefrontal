//! Where core's config files live.
//!
//! This is the only place core resolves them. The global file is
//! `<config home>/cortexkit/<basename>.jsonc`, where the config home is the
//! daemon's own (`cortexkit_store_types::resolve_config_home`): `$XDG_CONFIG_HOME`,
//! then `%APPDATA%` on Windows, then `$HOME/.config`. The daemon accepts a
//! settings declaration only at exactly that path. A project's file is
//! `<root>/.cortexkit/<basename>.jsonc`.

use std::path::{Path, PathBuf};

/// The config file's basename.
pub const CONFIG_BASENAME: &str = "prefrontal";

/// The project config directory under a repository root.
pub const PROJECT_CONFIG_DIR: &str = ".cortexkit";

/// The file name of both the global and the project config.
pub fn config_file_name() -> String {
    format!("{CONFIG_BASENAME}.jsonc")
}

/// The global config file. A test process that has a scratch test root (see
/// `test_paths`) gets a path inside that root, never the operator's file.
pub fn global_config_path() -> PathBuf {
    if let Some(path) = crate::test_paths::prefrontal_config_path() {
        return path;
    }
    PathBuf::from(cortexkit_store_types::resolve_config_home())
        .join("cortexkit")
        .join(config_file_name())
}

/// The project config file under a repository root.
pub fn project_config_path(root: &Path) -> PathBuf {
    root.join(PROJECT_CONFIG_DIR).join(config_file_name())
}

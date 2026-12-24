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
    settings_folder().join(config_file_name())
}

/// The folder that holds the global config file.
fn settings_folder() -> PathBuf {
    PathBuf::from(cortexkit_store_types::resolve_config_home()).join("cortexkit")
}

/// Where the person who runs Prefrontal keeps their own personas and flows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersonFolders {
    /// Holds `personas`, `flows`, `workspaces` and `agents`.
    pub settings: PathBuf,
    /// Holds the data folders of all programs, Prefrontal's among them.
    pub data_home: PathBuf,
}

impl PersonFolders {
    /// The folders of the person running this process, or `None` when the environment
    /// doesn't name them.
    pub fn from_environment() -> Option<Self> {
        Self::locate(
            cfg!(windows),
            crate::user_home(),
            settings_folder(),
            cortexkit_store_types::resolve_data_home().into(),
        )
    }

    /// The places on macOS and Linux below `home`.
    pub fn under_home(home: &Path) -> Self {
        Self {
            settings: home.join(".config/cortexkit"),
            data_home: home.join(".local/share"),
        }
    }

    /// On Windows the folders are those of the settings file and of the store. On macOS and
    /// Linux they are always below the home folder: `XDG_CONFIG_HOME` and `XDG_DATA_HOME`
    /// move only the settings file and the store, and files already there must stay in force.
    fn locate(
        windows: bool,
        home: Option<PathBuf>,
        settings: PathBuf,
        data_home: PathBuf,
    ) -> Option<Self> {
        if windows {
            // Without a usable variable both are relative, and would name folders below
            // whatever folder this process was started in.
            return (settings.is_absolute() && data_home.is_absolute()).then_some(Self {
                settings,
                data_home,
            });
        }
        home.filter(|home| !home.as_os_str().is_empty())
            .map(|home| Self::under_home(&home))
    }
}

/// The project config file under a repository root.
pub fn project_config_path(root: &Path) -> PathBuf {
    root.join(PROJECT_CONFIG_DIR).join(config_file_name())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_persons_own_files_lie_beside_the_settings_on_windows_and_below_home_elsewhere() {
        let root = Path::new(if cfg!(windows) {
            r"C:\people"
        } else {
            "/people"
        });
        let home = root.join("ada");
        let settings = root.join("roaming/cortexkit");
        let data_home = root.join("local");
        let locate = |windows, home: Option<&Path>, settings: &Path, data_home: &Path| {
            PersonFolders::locate(
                windows,
                home.map(Path::to_path_buf),
                settings.to_path_buf(),
                data_home.to_path_buf(),
            )
        };

        let beside_settings = Some(PersonFolders {
            settings: settings.clone(),
            data_home: data_home.clone(),
        });
        for home in [None, Some(Path::new("")), Some(home.as_path())] {
            assert_eq!(locate(true, home, &settings, &data_home), beside_settings);
        }
        let relative = Path::new(".config/cortexkit");
        assert_eq!(locate(true, Some(&home), relative, &data_home), None);
        assert_eq!(
            locate(true, Some(&home), &settings, Path::new(".local/share")),
            None
        );

        // The settings and data folders have moved here, as the XDG variables move them.
        assert_eq!(
            locate(false, Some(&home), &settings, &data_home),
            Some(PersonFolders {
                settings: home.join(".config/cortexkit"),
                data_home: home.join(".local/share"),
            })
        );
        for home in [None, Some(Path::new(""))] {
            assert_eq!(locate(false, home, &settings, &data_home), None);
        }
    }
}

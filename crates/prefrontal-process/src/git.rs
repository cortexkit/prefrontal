use std::{borrow::Cow, ffi::OsStr, fmt, io, path::Path};

#[cfg(windows)]
const LONG_PATHS_CONFIG: [&str; 2] = ["-c", "core.longpaths=true"];

/// A Git spawn refused because the macOS shim has no developer Git to launch.
/// Returned inside an `io::Error` of kind `NotFound`.
#[derive(Debug)]
pub struct GitDeveloperToolsUnavailable;

impl fmt::Display for GitDeveloperToolsUnavailable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("git needs the macOS Command Line Tools, which are not installed; features that use git stay off until they are")
    }
}

impl std::error::Error for GitDeveloperToolsUnavailable {}

impl crate::Command {
    /// Start Git for internal use, with untranslated output and the platform's filesystem options.
    pub fn git() -> Self {
        Self::git_with_executable("git")
    }

    /// Start Git for internal use at an explicitly selected executable.
    pub fn git_with_executable(executable: impl AsRef<OsStr>) -> Self {
        let mut command = Self::new(executable);
        // Git translates both diagnostics and the lock reason written during `worktree add`.
        command.env("LC_ALL", "C").env("LANGUAGE", "");
        #[cfg(target_os = "macos")]
        {
            command.git_executable = true;
        }
        #[cfg(windows)]
        command.args(LONG_PATHS_CONFIG);
        command
    }

    /// Check the default Git before starting maintenance that requires it.
    /// On macOS this resolves the default Git and runs the same developer-tools check
    /// as a spawn, without executing Git.
    pub fn check_default_git_availability() -> io::Result<()> {
        #[cfg(target_os = "macos")]
        {
            let program = crate::default_program(OsStr::new("git"));
            let path = std::env::var_os("PATH");
            let executable = crate::macos::resolve_program(&program, path.as_deref(), None)?;
            crate::git_macos::check(&executable, None, true)?;
        }
        Ok(())
    }
}

/// Start Git for fixtures that deliberately use the native spawn route.
pub fn native_git_command() -> std::process::Command {
    let command = std::process::Command::new("git");
    #[cfg(windows)]
    let command = {
        let mut command = command;
        command.args(LONG_PATHS_CONFIG);
        command
    };
    command
}

/// Render a filesystem operand (not a ref or pathspec) for Git. Git for Windows
/// interprets a verbatim drive path as `//?/C:/...`, not as a drive path. Give it
/// the ordinary drive or UNC spelling and let `core.longpaths` handle expansion.
pub fn git_path(path: &Path) -> Cow<'_, Path> {
    crate::strip_windows_verbatim_prefix(path)
}

/// Render a UTF-8 filesystem operand for Git without changing other arguments.
pub fn git_path_str(path: &str) -> Cow<'_, str> {
    match git_path(Path::new(path)) {
        Cow::Borrowed(_) => Cow::Borrowed(path),
        Cow::Owned(path) => Cow::Owned(path.into_os_string().into_string().expect("UTF-8 path")),
    }
}

/// Convert a UTF-8 repository-relative path to a Git or provenance key.
/// Backslashes are separators on Windows but literal filename bytes on Unix.
pub fn git_relative_key(path: &str) -> Cow<'_, str> {
    #[cfg(windows)]
    if path.contains('\\') {
        return Cow::Owned(path.replace('\\', "/"));
    }
    Cow::Borrowed(path)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn git_builder_sets_only_windows_long_path_support() {
        let wrapped = crate::Command::git();
        let native = native_git_command();
        #[cfg(windows)]
        let expected = LONG_PATHS_CONFIG.as_slice();
        #[cfg(not(windows))]
        let expected: &[&str] = &[];
        assert!(wrapped.get_args().eq(expected.iter().map(OsStr::new)));
        assert!(native.get_args().eq(expected.iter().map(OsStr::new)));
    }

    #[test]
    fn git_path_only_translates_windows_drive_and_unc_paths() {
        let drive = r"\\?\C:\a directory\é";
        let unc = r"\\?\UNC\server\share\é";
        #[cfg(windows)]
        {
            assert_eq!(git_path_str(drive), r"C:\a directory\é");
            assert_eq!(git_path_str(unc), r"\\server\share\é");
        }
        #[cfg(not(windows))]
        {
            assert_eq!(git_path_str(drive), drive);
            assert_eq!(git_path_str(unc), unc);
        }
        let device = r"\\?\Volume{GUID}\directory";
        assert_eq!(git_path_str(device), device);
        assert_eq!(git_path_str("relative/repo"), "relative/repo");
    }

    #[test]
    fn git_relative_keys_use_slashes_for_nested_native_paths() {
        let native = Path::new(".cortexkit")
            .join("prefrontal")
            .join("drafts")
            .join("hydrated.md");
        assert_eq!(
            git_relative_key(native.to_str().unwrap()),
            ".cortexkit/prefrontal/drafts/hydrated.md"
        );
        #[cfg(unix)]
        assert_eq!(
            git_relative_key(r"drafts/literal\name.md"),
            r"drafts/literal\name.md"
        );
    }
}

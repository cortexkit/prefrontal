use std::{
    env,
    ffi::OsStr,
    io,
    path::{Path, PathBuf},
    process::Command,
    sync::OnceLock,
};

use crate::strip_windows_verbatim_prefix;

const REFUSAL: &str = "Git for Windows was not found: either no git.exe is on PATH, or the installation that `git --exec-path` points into has no bin\\sh.exe and bin\\bash.exe; install Git for Windows and put it on PATH";

/// The launchers in Git for Windows' `bin` directory, not MSYS' `usr\bin`.
#[derive(Debug, Eq, PartialEq)]
pub struct GitShells {
    pub sh: PathBuf,
    pub bash: PathBuf,
}

/// Locates Git for Windows' shells on the current `PATH`. Only success is cached.
pub fn git_shells() -> io::Result<&'static GitShells> {
    static SHELLS: OnceLock<GitShells> = OnceLock::new();
    cached_shells(&SHELLS, || {
        let path = env::var_os("PATH").ok_or_else(shell_not_found)?;
        git_shells_with_path(&path)
    })
}

fn cached_shells(
    cache: &OnceLock<GitShells>,
    locate: impl FnOnce() -> io::Result<GitShells>,
) -> io::Result<&GitShells> {
    if let Some(shells) = cache.get() {
        return Ok(shells);
    }
    let shells = locate()?;
    Ok(cache.get_or_init(|| shells))
}

/// Locates Git for Windows' shells with an explicit `PATH`, bypassing the cache.
pub fn git_shells_with_path(path: &OsStr) -> io::Result<GitShells> {
    // A bare executable name can be found outside PATH on Windows. Resolve it
    // here so a caller-supplied PATH with no Git always refuses.
    let git = env::split_paths(path)
        .filter(|dir| !dir.as_os_str().is_empty())
        .filter_map(|dir| std::path::absolute(dir.join("git.exe")).ok())
        .find(|git| git.is_file())
        .ok_or_else(shell_not_found)?;
    let output = Command::new(git)
        .env("PATH", path)
        .arg("--exec-path")
        .output()
        .map_err(|error| io::Error::new(error.kind(), REFUSAL))?;
    if !output.status.success() {
        return Err(shell_not_found());
    }
    shells_from_exec_path(&output.stdout, Path::is_file)
}

fn shell_not_found() -> io::Error {
    io::Error::new(io::ErrorKind::NotFound, REFUSAL)
}

fn shells_from_exec_path(stdout: &[u8], is_file: impl Fn(&Path) -> bool) -> io::Result<GitShells> {
    let stdout = std::str::from_utf8(stdout).map_err(|_| shell_not_found())?;
    let exec_path = Path::new(stdout.trim_end_matches(['\r', '\n']));
    if !exec_path.is_absolute() {
        return Err(shell_not_found());
    }
    for root in exec_path.ancestors() {
        // Git's MSYS binaries are not the launchers in the installation's bin directory.
        if root
            .file_name()
            .is_some_and(|name| name.eq_ignore_ascii_case("usr"))
        {
            continue;
        }
        let bin = root.join("bin");
        let sh = bin.join("sh.exe");
        if !is_file(&sh) {
            continue;
        }
        let bash = bin.join("bash.exe");
        if !is_file(&bash) {
            return Err(shell_not_found());
        }
        return Ok(GitShells {
            sh: strip_windows_verbatim_prefix(&sh).into_owned(),
            bash: strip_windows_verbatim_prefix(&bash).into_owned(),
        });
    }
    Err(shell_not_found())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn takes_both_shells_from_the_git_root_with_spaces() {
        let sh = PathBuf::from(r"C:\Program Files\Git\bin\sh.exe");
        let bash = PathBuf::from(r"C:\Program Files\Git\bin\bash.exe");
        let usr_sh = Path::new(r"C:\Program Files\Git\usr\bin\sh.exe");
        let usr_bash = Path::new(r"C:\Program Files\Git\usr\bin\bash.exe");
        let exists = |path: &Path| [sh.as_path(), bash.as_path(), usr_sh, usr_bash].contains(&path);

        let shells =
            shells_from_exec_path(b"C:/Program Files/Git/mingw64/libexec/git-core\r\n", exists)
                .unwrap();
        assert_eq!((&shells.sh, &shells.bash), (&sh, &bash));

        let shells =
            shells_from_exec_path(b"C:/Program Files/Git/usr/libexec/git-core\r\n", exists)
                .unwrap();
        assert_eq!((shells.sh, shells.bash), (sh, bash));
    }

    #[test]
    fn refuses_a_git_root_missing_bash_in_bin() {
        let files = [
            Path::new(r"C:\Git\bin\sh.exe"),
            Path::new(r"C:\Git\usr\bin\bash.exe"),
        ];
        let error = shells_from_exec_path(b"C:/Git/mingw64/libexec/git-core\n", |path| {
            files.contains(&path)
        })
        .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::NotFound);
    }

    #[test]
    fn refuses_if_git_is_missing_from_explicit_path() {
        let error = git_shells_with_path(OsStr::new("")).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::NotFound);
        assert_eq!(error.to_string(), REFUSAL);
    }

    #[test]
    fn probes_installed_git_with_explicit_path() {
        let path = env::var_os("PATH").expect("Git for Windows must be on PATH");
        let shells = git_shells_with_path(&path).expect("locate the installed Git for Windows");
        assert!(shells.sh.is_file());
        assert!(shells.bash.is_file());
        assert_eq!(shells.sh.parent(), shells.bash.parent());
    }

    #[test]
    fn retries_failed_discovery_and_keeps_success() {
        let cache = OnceLock::new();
        assert!(cached_shells(&cache, || Err(shell_not_found())).is_err());

        let expected = GitShells {
            sh: PathBuf::from(r"C:\Git\bin\sh.exe"),
            bash: PathBuf::from(r"C:\Git\bin\bash.exe"),
        };
        let first = cached_shells(&cache, || Ok(expected)).unwrap();
        let second =
            cached_shells(&cache, || panic!("successful discovery must not run again")).unwrap();
        assert!(std::ptr::eq(first, second));
    }
}

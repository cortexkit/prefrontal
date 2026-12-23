use std::{
    ffi::OsStr,
    io,
    os::unix::ffi::OsStrExt,
    path::Path,
    process::Output,
    sync::Mutex,
    time::{Duration, Instant},
};

const SYSTEM_GIT: &str = "/usr/bin/git";
const PROBE_TTL: Duration = Duration::from_secs(30);

pub(super) fn check(program: &Path, cwd: Option<&Path>, git_executable: bool) -> io::Result<()> {
    if !git_executable && program.file_name() != Some(OsStr::new("git")) {
        return Ok(());
    }
    let relative;
    let executable = match cwd {
        Some(cwd) if program.is_relative() => {
            relative = cwd.join(program);
            relative.as_path()
        }
        _ => program,
    };
    #[cfg(test)]
    if let Some(result) = tests::check(executable) {
        return result;
    }
    static CACHE: ProbeCache = ProbeCache(Mutex::new(None));
    CACHE.check(executable, Path::new(SYSTEM_GIT), || {
        crate::Command::new("/usr/bin/xcode-select")
            .arg("-p")
            .output()
    })
}

#[derive(Default)]
struct ProbeCache(Mutex<Option<(Instant, bool)>>);

impl ProbeCache {
    fn check(
        &self,
        executable: &Path,
        shim: &Path,
        run_xcode_select: impl FnOnce() -> io::Result<Output>,
    ) -> io::Result<()> {
        // A PATH entry can be a symlink to Apple's shim rather than the shim's own directory.
        let is_shim =
            executable == shim || executable.canonicalize().is_ok_and(|path| path == shim);
        if !is_shim || self.available(Instant::now(), || developer_tools_present(run_xcode_select))
        {
            return Ok(());
        }
        Err(io::Error::new(
            io::ErrorKind::NotFound,
            crate::GitDeveloperToolsUnavailable,
        ))
    }

    fn available(&self, now: Instant, probe: impl FnOnce() -> bool) -> bool {
        let mut cached = self.0.lock().unwrap_or_else(|error| error.into_inner());
        if let Some((checked, available)) = *cached {
            if now.saturating_duration_since(checked) < PROBE_TTL {
                return available;
            }
        }
        let available = probe();
        *cached = Some((now, available));
        available
    }
}

fn developer_tools_present(run_xcode_select: impl FnOnce() -> io::Result<Output>) -> bool {
    let Ok(output) = run_xcode_select() else {
        return false;
    };
    let path = output.stdout.strip_suffix(b"\n").unwrap_or(&output.stdout);
    let directory = Path::new(OsStr::from_bytes(path));
    output.status.success() && directory.is_absolute() && directory.join("usr/bin/git").is_file()
}

#[cfg(test)]
mod tests;

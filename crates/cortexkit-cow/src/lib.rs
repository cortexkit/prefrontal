//! Copy-on-write tree materialization for the supported host filesystems.
//!
//! APFS uses `clonefile(2)` on macOS and Linux uses per-file FICLONE reflinks.
//! Callers select the backend for their host and provide a writable destination.
//! On other hosts, both backends report unavailable rather than falling back
//! to a byte-for-byte copy.
//!
//! Git's quoted path decoder is also exported for callers that must safely
//! interpret paths in command output.
//!
//! The two backends are adapted from the `pi-iso` crate of
//! <https://github.com/can1357/oh-my-pi>, under the MIT license. Its notice is in
//! `licenses/oh-my-pi.txt`, from where every release takes it.

use std::{fmt, path::Path};
#[cfg(any(target_os = "macos", target_os = "linux"))]
use std::{fs, path::PathBuf};

mod apfs;
mod file;
mod git_path;
mod linux_reflink;

pub use file::{clone_private_file, clone_supported_between, rename_for_restore};
pub use git_path::decode_git_quoted_path;

/// Identifies one of the two copy-on-write implementations used by callers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BackendKind {
    /// APFS `clonefile(2)` reflink clone (macOS).
    Apfs,
    /// Linux `FICLONE` per-file reflink tree (btrfs, XFS+reflink, bcachefs, …).
    LinuxReflink,
}

impl BackendKind {
    /// Stable identifier used in hydration diagnostics.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Apfs => "apfs",
            Self::LinuxReflink => "linux-reflink",
        }
    }
}

/// Result of a backend probe.
///
/// `available == false` means [`IsolationBackend::start`] will fail with
/// [`IsoError::Unavailable`]; `reason` is a human-readable explanation
/// suitable for surfacing in a UI.
#[derive(Debug, Clone)]
pub struct ProbeResult {
    pub available: bool,
    pub reason: Option<String>,
}

impl ProbeResult {
    pub const fn available() -> Self {
        Self {
            available: true,
            reason: None,
        }
    }

    pub fn unavailable(reason: impl Into<String>) -> Self {
        Self {
            available: false,
            reason: Some(reason.into()),
        }
    }
}

/// Error returned by a backend operation.
#[derive(Debug, Clone)]
pub enum IsoError {
    Unavailable(String),
    Other(String),
}

impl IsoError {
    pub fn unavailable(msg: impl Into<String>) -> Self {
        Self::Unavailable(msg.into())
    }

    pub fn other(msg: impl Into<String>) -> Self {
        Self::Other(msg.into())
    }

    pub fn message(&self) -> &str {
        match self {
            Self::Unavailable(m) | Self::Other(m) => m,
        }
    }
}

impl std::fmt::Display for IsoError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.message())
    }
}

impl std::error::Error for IsoError {}

pub type IsoResult<T> = Result<T, IsoError>;

/// Backend contract.
///
/// `lower` is the source tree; `merged` is the destination where its writable
/// copy-on-write view is materialised. `stop` removes the materialized tree.
///
/// `start` / `stop` are synchronous because the platform primitives they wrap
/// (`clonefile` and FICLONE) are blocking syscalls.
pub trait IsolationBackend: Send + Sync {
    fn kind(&self) -> BackendKind;

    fn probe(&self) -> ProbeResult;

    fn start(&self, lower: &Path, merged: &Path) -> IsoResult<()>;

    fn stop(&self, merged: &Path) -> IsoResult<()>;
}

/// Return one of the two retained backends.
pub fn backend(kind: BackendKind) -> &'static dyn IsolationBackend {
    match kind {
        BackendKind::Apfs => apfs::backend(),
        BackendKind::LinuxReflink => linux_reflink::backend(),
    }
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
pub(crate) fn canonical_existing_dir(path: &Path, operation: &str) -> IsoResult<PathBuf> {
    let resolved = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir().map_or_else(|_| path.to_path_buf(), |cwd| cwd.join(path))
    };
    let meta = fs::metadata(&resolved).map_err(|err| {
        IsoError::other(format!(
            "invalid {operation} source {}: {err}",
            resolved.display()
        ))
    })?;
    if !meta.is_dir() {
        return Err(IsoError::other(format!(
            "{operation} source {} is not a directory",
            resolved.display()
        )));
    }
    Ok(fs::canonicalize(&resolved).unwrap_or(resolved))
}

#[cfg(all(test, not(any(target_os = "macos", target_os = "linux"))))]
mod tests {
    use std::fs;

    use prefrontal_test_support::ScratchDir;

    use super::{backend, BackendKind};

    #[test]
    fn unsupported_host_does_not_materialize_or_remove_trees() {
        let scratch = ScratchDir::new("cow-unavailable");
        let lower = scratch.path().join("lower");
        let merged = scratch.path().join("merged");
        let existing = scratch.path().join("existing");
        fs::create_dir(&lower).unwrap();
        fs::write(lower.join("source"), b"source bytes").unwrap();
        fs::create_dir(&existing).unwrap();
        fs::write(existing.join("keep"), b"keep these bytes").unwrap();

        for kind in [BackendKind::Apfs, BackendKind::LinuxReflink] {
            let backend = backend(kind);
            let probe = backend.probe();
            assert!(!probe.available, "{kind:?}");
            let error = backend.start(&lower, &merged).unwrap_err();
            assert!(
                matches!(error, crate::IsoError::Unavailable(_)),
                "{kind:?}: {error}"
            );
            assert_eq!(probe.reason.as_deref(), Some(error.message()));
            assert!(!merged.try_exists().unwrap(), "{kind:?}");

            backend.stop(&existing).unwrap();
            assert_eq!(
                fs::read(existing.join("keep")).unwrap(),
                b"keep these bytes"
            );
        }
    }
}

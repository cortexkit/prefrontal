//! Resolve worker paths from core's seal and the repository's common-side registration.

use super::{current, refusal, seal, WorkerGit};
use std::{io::ErrorKind, path::Path};

fn lookup_physical(
    path: &Path,
    names: &seal::CandidateSeals,
    require_unique_registration: bool,
) -> Result<Option<WorkerGit>, String> {
    for candidate in path.ancestors() {
        if let Some(sealed) = names.load(candidate)? {
            let label = candidate.to_string_lossy();
            // Commands use the sealed admin directly and validate its links and
            // fingerprints before invoking Git. Recovery still checks uniqueness.
            let admin_id = if require_unique_registration {
                None
            } else {
                Some(
                    sealed
                        .admin
                        .file_name()
                        .and_then(|id| id.to_str())
                        .ok_or_else(|| {
                            refusal(&label, "the common-side Git registration changed")
                        })?,
                )
            };
            let mut worker = WorkerGit::in_common(
                &sealed.common,
                candidate,
                admin_id,
                sealed.base.as_deref(),
                &label,
            )?;
            if worker.admin() != sealed.admin {
                return Err(refusal(&label, "the common-side Git registration changed"));
            }
            worker.source = sealed.source;
            return Ok(Some(worker));
        }
    }
    Ok(None)
}

pub(crate) fn lookup(path: &Path) -> Result<Option<WorkerGit>, String> {
    lookup_with_registration(path, false)
}

fn lookup_with_registration(
    path: &Path,
    require_unique_registration: bool,
) -> Result<Option<WorkerGit>, String> {
    if let Some(worker) = current(path) {
        return Ok(Some(worker));
    }
    let names = seal::CandidateSeals::read();
    for ancestor in path.ancestors().filter(|path| path.is_absolute()) {
        if names.load(ancestor)?.is_some() {
            // Treat a known checkout whose directory was replaced by a symlink
            // as changed, not as permission to discover the destination's Git.
            let reason = match ancestor.canonicalize() {
                Ok(physical)
                    if prefrontal_process::git_path(&physical)
                        == prefrontal_process::git_path(ancestor) =>
                {
                    return lookup_physical(ancestor, &names, require_unique_registration);
                }
                // A dangling symlink also fails to canonicalize with NotFound.
                Err(error)
                    if error.kind() == ErrorKind::NotFound
                        && ancestor
                            .symlink_metadata()
                            .is_err_and(|error| error.kind() == ErrorKind::NotFound) =>
                {
                    "recorded checkout directory is missing"
                }
                _ => "recorded checkout path changed",
            };
            return Err(refusal(&ancestor.to_string_lossy(), reason));
        }
    }
    let physical = match path.canonicalize() {
        Ok(path) => path,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.to_string()),
    };
    if path.as_os_str() == physical.as_os_str() {
        return Ok(None);
    }
    lookup_physical(&physical, &names, require_unique_registration)
}

pub(crate) fn require(path: &Path) -> Result<WorkerGit, String> {
    lookup_with_registration(path, true)?
        .filter(|worker| {
            path == worker.checkout
                || path == worker.recorded_checkout
                || path.canonicalize().as_deref().ok() == Some(&worker.checkout)
        })
        .ok_or_else(|| {
            refusal(
                &path.to_string_lossy(),
                "no protection for this exact Git checkout",
            )
        })
}

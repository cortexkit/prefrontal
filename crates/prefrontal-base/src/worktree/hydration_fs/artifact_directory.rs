use super::{ancestor, names, open_root, remove_directory_if, stat, unlink, Kind};
use std::ffi::{OsStr, OsString};
use std::fs::File;
use std::io;
use std::path::{Component, Path};

/// A task-output directory held open for all lookups and removals. Each component
/// below the trusted project directory is opened without following links.
pub(crate) struct ArtifactDirectory(File);

impl ArtifactDirectory {
    pub(crate) fn open(project: &Path) -> io::Result<Option<Self>> {
        let mut directory = open_root(project)?;
        for component in Path::new(crate::task_output::OUTPUT_DIR).components() {
            let Component::Normal(name) = component else {
                return Err(io::ErrorKind::InvalidInput.into());
            };
            if stat(&directory, name)?.and_then(|entry| entry.kind()) != Some(Kind::Directory) {
                return Ok(None);
            }
            directory = match ancestor(&directory, name) {
                Ok(directory) => directory,
                Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
                Err(error) => return Err(error),
            };
        }
        Ok(Some(Self(directory)))
    }

    pub(crate) fn names(&self) -> io::Result<Vec<OsString>> {
        names(&self.0)
    }

    pub(crate) fn matches(
        &self,
        name: &OsStr,
        kind: Kind,
        modified_before: Option<(i64, u32)>,
    ) -> io::Result<bool> {
        // The native operations accept a name relative to the open handle, not a path.
        let mut components = Path::new(name).components();
        if components.next() != Some(Component::Normal(name)) || components.next().is_some() {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let Some(entry) = stat(&self.0, name)? else {
            return Ok(false);
        };
        if entry.kind() != Some(kind) {
            return Ok(false);
        }
        if let Some(cutoff) = modified_before {
            let stamp = entry.stamp(false)?;
            return Ok((stamp.seconds, stamp.nanos) < cutoff);
        }
        Ok(true)
    }

    pub(crate) fn remove(
        &self,
        name: &OsStr,
        kind: Kind,
        modified_before: Option<(i64, u32)>,
    ) -> io::Result<bool> {
        if !self.matches(name, kind, modified_before)? {
            return Ok(false);
        }
        let result = if kind == Kind::Directory {
            remove_directory_if(&self.0, name, Path::new(name), |directory| {
                modified_before.map_or(Ok(true), |cutoff| tree_is_old(directory, cutoff))
            })
        } else {
            unlink(&self.0, name, false).map(|()| true)
        };
        match result {
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
            result => result,
        }
    }
}

fn tree_is_old(directory: &File, cutoff: (i64, u32)) -> io::Result<bool> {
    let Some(open_directory) = stat(directory, OsStr::new("."))? else {
        return Ok(false);
    };
    let stamp = open_directory.stamp(false)?;
    if (stamp.seconds, stamp.nanos) >= cutoff {
        return Ok(false);
    }
    // In-place writes age the file, not its parent. Inspect every entry before
    // removing any, using the link's own mtime rather than its target's.
    for name in names(directory)? {
        let Some(entry) = stat(directory, &name)? else {
            continue;
        };
        let Some(kind) = entry.kind() else {
            return Ok(false);
        };
        if kind == Kind::Directory {
            if !tree_is_old(&ancestor(directory, &name)?, cutoff)? {
                return Ok(false);
            }
        } else {
            let stamp = entry.stamp(kind == Kind::Symlink)?;
            if (stamp.seconds, stamp.nanos) >= cutoff {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

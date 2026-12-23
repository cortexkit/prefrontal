//! Publish move bytes before recording their names in SQLite.

use std::io;
use std::path::{Path, PathBuf};
use tempfile::NamedTempFile;

/// A spool has no predetermined final name. Keep its prefix so the normal
/// collector can recognize unpublished checkpoints after a crash.
pub(super) fn stage(file: NamedTempFile) -> io::Result<PathBuf> {
    #[cfg(windows)]
    {
        // A distinct final name makes the directory update a write-through rename.
        let path = file.path().with_extension("ready");
        publish(file, &path)?;
        Ok(path)
    }
    #[cfg(not(windows))]
    {
        file.as_file().sync_all()?;
        let (_, path) = file.keep().map_err(|err| err.error)?;
        let dir = path.parent().expect("move spool directory");
        let result = sync_dir(dir).and_then(|()| sync_dir(dir.parent().expect("artifact root")));
        if let Err(error) = result {
            let _ = std::fs::remove_file(&path);
            return Err(error);
        }
        Ok(path)
    }
}

#[cfg(not(windows))]
fn sync_dir(dir: &Path) -> io::Result<()> {
    std::fs::File::open(dir)?.sync_all()
}

pub(super) fn publish(file: NamedTempFile, destination: &Path) -> io::Result<()> {
    file.as_file().sync_all()?;
    #[cfg(windows)]
    {
        // keep clears the Windows temporary attribute before publication.
        let (handle, temporary) = file.keep().map_err(|err| err.error)?;
        drop(handle);
        let result =
            prefrontal_base::private_state::move_file_write_through(&temporary, destination);
        if result.is_err() {
            let _ = std::fs::remove_file(&temporary);
        }
        result
    }
    #[cfg(not(windows))]
    {
        file.persist_noclobber(destination)
            .map_err(|err| err.error)?;
        sync_dir(destination.parent().expect("artifact directory"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn move_files_keep_spool_prefix_and_never_replace_a_published_file() {
        let root = prefrontal_core_store::ScratchDir::new("move-publish");
        let dir = root.join(".agent-moves");
        prefrontal_base::private_state::create_private_dir(&dir).unwrap();
        for prefix in [
            prefrontal_core_store::agent_move::PREPARE_SPOOL_PREFIX,
            "cut-",
        ] {
            let mut file = tempfile::Builder::new()
                .prefix(prefix)
                .tempfile_in(&dir)
                .unwrap();
            file.write_all(b"saved").unwrap();
            let path = stage(file).unwrap();
            assert!(path
                .file_name()
                .unwrap()
                .to_str()
                .unwrap()
                .starts_with(prefix));
            assert_eq!(std::fs::read(&path).unwrap(), b"saved");
            let mut other = NamedTempFile::new_in(&dir).unwrap();
            other.write_all(b"different").unwrap();
            let temporary = other.path().to_owned();
            assert_eq!(
                publish(other, &path).unwrap_err().kind(),
                io::ErrorKind::AlreadyExists
            );
            assert!(!temporary.try_exists().unwrap());
            assert_eq!(std::fs::read(&path).unwrap(), b"saved");
        }
    }
}

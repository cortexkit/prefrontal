use std::io::{self, Write};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

pub const CATALOG_FILE_NAME: &str = "engram-catalog.json";
pub const CATALOG_BYTES: &[u8] = include_bytes!("../../prefrontal-core-module/engram-catalog.json");

/// Write the engram catalog at startup; file I/O failures must not prevent core from booting.
/// The folder is prefrontal's own data folder under the daemon's data home
/// (`$XDG_DATA_HOME`, then `%LOCALAPPDATA%` on Windows, then `$HOME/.local/share`).
pub fn write_startup_catalog() {
    let directory = std::path::PathBuf::from(cortexkit_store_types::resolve_data_home())
        .join(prefrontal_core::DATA_DIRECTORY);
    let retired = directory.join("github-app-pems");
    match remove_empty_retired_directory(&retired) {
        Ok(Some(file_count)) => {
            eprintln!("[prefrontal] the retired GitHub App key folder {} still holds {file_count} file(s); prefrontal left it untouched. Move any key into the vault, then delete the folder.", retired.display());
        }
        Ok(None) => {}
        Err(error) => eprintln!(
            "[prefrontal] could not check the retired GitHub App key folder {}: {error}",
            retired.display()
        ),
    }
    if let Err(error) = write_catalog_at(&directory, CATALOG_BYTES) {
        eprintln!(
            "[{}] WARN: could not write engram catalog: {error}",
            prefrontal_core::MODULE_ID
        );
    }
}

fn remove_empty_retired_directory(path: &Path) -> io::Result<Option<usize>> {
    match std::fs::remove_dir(path) {
        Ok(()) => Ok(None),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) if error.kind() == io::ErrorKind::DirectoryNotEmpty => std::fs::read_dir(path)?
            .try_fold(0, |count, entry| entry.map(|_| count + 1))
            .map(Some),
        Err(error) => Err(error),
    }
}

pub fn write_catalog_at(directory: &Path, bytes: &[u8]) -> io::Result<bool> {
    crate::private_state::create_private_dir(directory)?;
    let destination = directory.join(CATALOG_FILE_NAME);
    match std::fs::symlink_metadata(&destination) {
        Ok(metadata) if metadata.file_type().is_file() => {
            if std::fs::read(&destination)? == bytes {
                return Ok(false);
            }
        }
        Ok(_) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }

    static NEXT_TEMP: AtomicU64 = AtomicU64::new(0);
    let (temporary, mut file) = loop {
        let sequence = NEXT_TEMP.fetch_add(1, Ordering::Relaxed);
        let path = directory.join(format!(
            ".{CATALOG_FILE_NAME}.tmp-{}-{sequence}",
            std::process::id()
        ));
        match crate::private_state::create_new_private_file(&path) {
            Ok(file) => break (path, file),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error),
        }
    };

    let result = (|| {
        file.write_all(bytes)?;
        file.sync_all()?;
        drop(file);
        std::fs::rename(&temporary, &destination)
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&temporary);
    }
    result.map(|()| true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retired_directory_cleanup_removes_only_empty_directories() {
        let scratch = prefrontal_test_support::ScratchDir::new("retired-github-app-pems");
        let directory = scratch.path().join("github-app-pems");
        assert_eq!(remove_empty_retired_directory(&directory).unwrap(), None);

        std::fs::create_dir(&directory).unwrap();
        assert_eq!(remove_empty_retired_directory(&directory).unwrap(), None);
        assert!(!directory.exists());

        std::fs::create_dir(&directory).unwrap();
        let key = directory.join("test.pem");
        std::fs::write(&key, b"fixture bytes").unwrap();
        std::fs::create_dir(directory.join("nested")).unwrap();
        assert_eq!(remove_empty_retired_directory(&directory).unwrap(), Some(2));
        assert_eq!(std::fs::read(key).unwrap(), b"fixture bytes");
        assert!(directory.join("nested").is_dir());
    }
}

use super::rollback::{kept_names, NotReplaced, OwnFile, TakenBack};
use super::{copy_temp_name, is_launch_version};
use crate::worktree::hydration_fs::windows as rooted;
use std::ffi::{OsStr, OsString};
use std::fs::{File, Metadata};
use std::io::{self, Read};
use std::path::Path;
use windows_sys::Win32::Foundation::{ERROR_CANT_ACCESS_FILE, ERROR_SHARING_VIOLATION};

pub(super) use rooted::mkdir as create_directory;
pub(crate) use rooted::{ancestor as open_directory, inspect_child};

pub fn open_root(root: &Path) -> io::Result<File> {
    rooted::open_directory_path(&prefrontal_core::stored_path::resolve_stored_path(root))
}

pub(super) fn refused_link(error: &io::Error) -> bool {
    error.raw_os_error() == Some(ERROR_CANT_ACCESS_FILE as i32)
}

pub(super) fn script_is_executable(_: &Metadata) -> bool {
    false
}

pub(super) fn set_script_mode(_: &File, _: u32) -> io::Result<()> {
    Ok(()) // Windows has no per-file owner execute bit to carry.
}

pub(super) fn create_temporary(directory: &File, name: &OsStr, _: u32) -> io::Result<File> {
    rooted::create_regular(directory, name)
}

pub(super) fn unlink_at(directory: &File, name: &OsStr) {
    let _ = rooted::unlink(directory, name, false);
}

pub(super) fn rename_noreplace(
    directory: &File,
    temporary: &OsStr,
    name: &OsStr,
) -> io::Result<()> {
    let staged = rooted::open_for_rename(directory, temporary)?;
    rooted::publish(&staged, directory, name, false)
}

pub(super) struct ReplacementBackup {
    displaced: File,
    sibling: OsString,
    published: File,
}

pub(super) fn delete_backup(_: &File, backup: ReplacementBackup) {
    let _ = rooted::delete_open_windows_entry(&backup.displaced);
}

/// These handles share only reading, so while one is open nobody can edit, move or replace its
/// file. That holds for a replacement from its publication on; a file published at a free path
/// is opened and compared here. Neither has to be moved aside first.
pub(super) fn take_back_at(
    directory: &File,
    name: &OsStr,
    own: &OwnFile,
    displaced: Option<ReplacementBackup>,
    id: &str,
) -> TakenBack {
    let Some(backup) = displaced else {
        let error = match rooted::open_for_rename(directory, name) {
            Ok(mut file) => {
                let ours = own.matches(&mut file);
                ours.then(|| rooted::delete_open_windows_entry(&file).err())
                    .flatten()
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(error) => Some(error),
        };
        return TakenBack {
            error,
            ..Default::default()
        };
    };
    let error = rooted::delete_open_windows_entry(&backup.published).err();
    drop(backup.published);
    if error.is_none() && rooted::publish(&backup.displaced, directory, name, false).is_ok() {
        return TakenBack::default();
    }
    let mut earlier = backup.sibling;
    for kept in kept_names(name, id) {
        match rooted::publish(&backup.displaced, directory, &kept, false) {
            Ok(()) => {
                earlier = kept;
                break;
            }
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(_) => break,
        }
    }
    TakenBack {
        earlier: Some(earlier),
        error,
        ..Default::default()
    }
}

/// Opening the current file first keeps everybody else from changing it, so unlike on Unix no
/// newer save can turn up at the temporary name.
pub(super) fn replace_unchanged(
    directory: &File,
    temporary: &OsStr,
    name: &OsStr,
    launch_hash: &str,
    size_cap: usize,
    _: &OwnFile,
    _: &str,
) -> Result<ReplacementBackup, NotReplaced> {
    let replaced = || -> io::Result<ReplacementBackup> {
        let displaced = rooted::open_for_rename(directory, name).map_err(|error| {
            if error.kind() == io::ErrorKind::NotFound
                || error.raw_os_error() == Some(ERROR_SHARING_VIOLATION as i32)
            {
                io::ErrorKind::AlreadyExists.into()
            } else {
                error
            }
        })?;
        let mut bytes = Vec::new();
        (&displaced)
            .take(size_cap as u64 + 1)
            .read_to_end(&mut bytes)?;
        if bytes.len() > size_cap || !is_launch_version(launch_hash, &bytes, false) {
            return Err(io::ErrorKind::AlreadyExists.into());
        }
        let published = rooted::open_for_rename(directory, temporary)?;
        let sibling = loop {
            let sibling = copy_temp_name();
            match rooted::publish(&displaced, directory, &sibling, false) {
                Ok(()) => break sibling,
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(error) => return Err(error),
            }
        };
        if let Err(error) = rooted::publish(&published, directory, name, false) {
            if let Err(restore) = rooted::publish(&displaced, directory, name, false) {
                return Err(io::Error::other(format!(
                    "could not publish the new internal document ({error}) or put the original back ({restore}); the original is kept at {}",
                    sibling.to_string_lossy()
                )));
            }
            return Err(error);
        }
        Ok(ReplacementBackup {
            displaced,
            sibling,
            published,
        })
    };
    replaced().map_err(NotReplaced::from)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::internal_docs::content_hash;
    use prefrontal_test_support::ScratchDir;
    use std::fs;

    fn fixture() -> (ScratchDir, File) {
        let scratch = ScratchDir::new("windows-conditional-doc-publish");
        fs::write(scratch.join("report.md"), b"old bytes").unwrap();
        fs::write(scratch.join("staged"), b"new bytes").unwrap();
        let directory = open_root(scratch.path()).unwrap();
        (scratch, directory)
    }

    fn replace(directory: &File, expected: &[u8]) -> io::Result<ReplacementBackup> {
        let staged = inspect_child(directory, "staged".as_ref())?;
        let own = OwnFile::new(&staged, "report.md", b"new bytes")?;
        drop(staged);
        replace_unchanged(
            directory,
            "staged".as_ref(),
            "report.md".as_ref(),
            &content_hash(expected),
            1024,
            &own,
            "id",
        )
        .map_err(|refusal| refusal.error)
    }

    #[test]
    fn windows_doc_matching_hash_replaces_and_commits() {
        let (scratch, dir) = fixture();
        let backup = replace(&dir, b"old bytes").unwrap();
        assert_eq!(fs::read(scratch.join("report.md")).unwrap(), b"new bytes");
        let sibling = scratch.join(&backup.sibling);
        assert_eq!(fs::read(&sibling).unwrap(), b"old bytes");
        delete_backup(&dir, backup);
        assert!(!sibling.exists());
    }

    #[test]
    fn windows_doc_mismatched_hash_refuses_without_changing_either_file() {
        let (scratch, dir) = fixture();
        assert_eq!(
            replace(&dir, b"not the old bytes").err().unwrap().kind(),
            io::ErrorKind::AlreadyExists
        );
        assert_eq!(fs::read(scratch.join("report.md")).unwrap(), b"old bytes");
        assert_eq!(fs::read(scratch.join("staged")).unwrap(), b"new bytes");
    }

    #[test]
    fn windows_doc_existing_writer_blocks_replacement_even_when_hash_matches() {
        let (scratch, dir) = fixture();
        let writer = fs::OpenOptions::new()
            .write(true)
            .open(scratch.join("report.md"))
            .unwrap();
        assert_eq!(
            replace(&dir, b"old bytes").err().unwrap().kind(),
            io::ErrorKind::AlreadyExists
        );
        assert_eq!(fs::read(scratch.join("report.md")).unwrap(), b"old bytes");
        drop(writer);
        let backup = replace(&dir, b"old bytes").unwrap();
        let own = OwnFile::new(&backup.published, "report.md", b"new bytes").unwrap();
        let taken = take_back_at(&dir, "report.md".as_ref(), &own, Some(backup), "id");
        assert!(taken.earlier.is_none() && taken.error.is_none());
        assert_eq!(fs::read(scratch.join("report.md")).unwrap(), b"old bytes");
    }

    #[test]
    fn windows_prompt_document_refuses_a_junction() {
        let scratch = ScratchDir::new("windows-doc-junction");
        let outside = ScratchDir::new("windows-doc-outside");
        fs::create_dir(scratch.join(".cortexkit")).unwrap();
        fs::write(outside.join("report.md"), b"outside").unwrap();
        rooted::junction_for_test(outside.path(), &scratch.join(".cortexkit/internal-docs"));
        let entries = super::super::inspect_prompt_docs(
            scratch.path(),
            &[".cortexkit/internal-docs/report.md".into()],
        );
        assert_eq!(entries.len(), 1);
        assert!(entries[0].size.is_none());
        assert!(entries[0]
            .reason
            .as_deref()
            .is_some_and(|r| r.contains("unsafe")));
    }
}

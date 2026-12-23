use super::{Change, FileIdentity, Refusal, Status};
use std::fs::File;
use std::io::{self, Read};
use std::path::Path;

pub(super) fn named_disappeared(path: &str) -> Refusal {
    Refusal::new(
        "named_file_disappeared",
        format!("{path:?} was named for review but disappeared while the review was reading the checkout. Check the path, then ask again."),
    )
}

pub(super) fn untracked_change(path: String, status: Status) -> Change {
    Change {
        path,
        old_path: None,
        status,
        binary: false,
        additions: 0,
        deletions: 0,
        whole: true,
    }
}

pub(super) struct Untracked {
    pub identity: FileIdentity,
    pub prefix: Vec<u8>,
    file: Option<File>,
}

impl Untracked {
    pub fn open(root: &Path, path: &str) -> io::Result<Self> {
        let meta = root.join(path).symlink_metadata()?;
        if !meta.is_file() {
            let mode = if meta.is_symlink() {
                "120000"
            } else {
                "160000"
            };
            return Ok(Self {
                identity: FileIdentity {
                    mode: mode.into(),
                    id: String::new(),
                    size: meta.len(),
                },
                prefix: Vec::new(),
                file: None,
            });
        }
        let mut file =
            crate::internal_docs::open_relative_file(&open_checkout(root)?, Path::new(path))?;
        let meta = file.metadata()?;
        if !meta.is_file() {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let mode = if super::super::git::executable(&meta) {
            "100755"
        } else {
            "100644"
        };
        // Git's binary heuristic looks for NUL bytes in the first 8,000 bytes.
        // The same prefix supplies the shebang for extensionless scripts.
        let mut prefix = Vec::new();
        (&mut file).take(8_000).read_to_end(&mut prefix)?;
        Ok(Self {
            identity: FileIdentity {
                mode: mode.into(),
                id: String::new(),
                size: meta.len(),
            },
            prefix,
            file: Some(file),
        })
    }

    pub fn read(mut self, path: &str) -> Result<Vec<u8>, Refusal> {
        if let Some(mut file) = self.file.take() {
            file.read_to_end(&mut self.prefix)
                .map_err(|e| Refusal::new("file_read", format!("{path}: {e}")))?;
        }
        Ok(self.prefix)
    }
}

#[cfg(unix)]
fn open_checkout(root: &Path) -> io::Result<File> {
    use std::os::unix::fs::OpenOptionsExt;
    std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(root)
}

#[cfg(windows)]
fn open_checkout(root: &Path) -> io::Result<File> {
    crate::worktree::hydration_fs::windows::open_directory_path(root)
}

use std::{
    collections::HashSet,
    fs::{self, File, Metadata},
    io::{self, Read, Write},
    path::{Path, PathBuf},
    sync::atomic::Ordering,
};

use prefrontal_base::private_state::{
    create_new_private_file, create_private_dir, open_existing_private_file,
};

use cortexkit_restore::folder::{Destination, FolderEntry};

use super::{Progress, Refusal};

pub(super) fn destination_error(error: io::Error) -> Refusal {
    if error.kind() == io::ErrorKind::StorageFull {
        Refusal::NoRoom
    } else {
        Refusal::NoDestination
    }
}

fn invalid() -> io::Error {
    io::Error::from(io::ErrorKind::InvalidInput)
}

fn metadata(path: &Path) -> io::Result<Option<Metadata>> {
    let meta = match fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        // Junctions and other reparse points can redirect a path too.
        if meta.file_attributes() & 0x400 != 0 {
            return Err(invalid());
        }
    }
    if meta.is_symlink() || !(meta.is_dir() || meta.is_file()) {
        return Err(invalid());
    }
    Ok(Some(meta))
}

pub(super) fn directory_exists(path: &Path) -> io::Result<bool> {
    metadata(path)?.map_or(Ok(false), |meta| {
        if meta.is_dir() {
            Ok(true)
        } else {
            Err(invalid())
        }
    })
}

pub(super) fn regular_exists(path: &Path) -> io::Result<bool> {
    metadata(path)?.map_or(Ok(false), |meta| {
        if meta.is_file() {
            Ok(true)
        } else {
            Err(invalid())
        }
    })
}

pub(super) fn canonical_directory(path: &Path) -> io::Result<PathBuf> {
    if !directory_exists(path)? {
        return Err(io::Error::from(io::ErrorKind::NotFound));
    }
    path.canonicalize()
}

pub(super) fn canonical_destination(path: &Path) -> io::Result<PathBuf> {
    let name = path.file_name().ok_or_else(invalid)?;
    let parent = path.parent().ok_or_else(invalid)?;
    let parent = if parent.as_os_str().is_empty() {
        Path::new(".")
    } else {
        parent
    };
    let path = parent.canonicalize()?.join(name);
    if directory_exists(&path)? {
        path.canonicalize()
    } else {
        Ok(path)
    }
}

pub(super) fn disjoint(a: &Path, b: &Path) -> bool {
    !a.starts_with(b) && !b.starts_with(a)
}

pub(super) fn sync_dir(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    File::open(path)?.sync_all()?;
    // Windows uses write-through renames instead of opening a directory to sync it.
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

pub(super) fn sync_rename(from: &Path, to: &Path) -> io::Result<()> {
    let parent = from.parent().ok_or_else(invalid)?;
    let to_parent = to.parent().ok_or_else(invalid)?;
    sync_dir(to_parent)?;
    if parent != to_parent {
        sync_dir(parent)?;
    }
    Ok(())
}

pub(super) struct Inventory(Vec<PreparedEntry>);

struct PreparedEntry {
    source: PathBuf,
    target: &'static str,
    tree: Vec<Node>,
}

enum Node {
    Directory(PathBuf),
    File(PathBuf, u64),
}

/// The folders in which Fonsos without a project folder work.
const AGENT_FILES: &str = "prefrontal/agent-files";

fn destination(id: &str) -> Option<(&'static str, bool)> {
    Some(match id {
        "prefrontal/store" => ("store.db", true),
        "prefrontal/archive" => ("archive.db", true),
        "prefrontal/artifact-cas" => ("artifacts", false),
        "prefrontal/attachments" => ("attachments", false),
        "prefrontal/sidekick-answers" => ("sidekick-answers", false),
        AGENT_FILES => ("agents", false),
        _ => return None,
    })
}

impl Inventory {
    pub(super) fn read(handoff: &Path, entries: &[FolderEntry]) -> Result<Self, Refusal> {
        if entries.iter().any(|entry| {
            prefrontal_core_store::restore_check::advertised_formats_are_newer(&entry.formats)
        }) {
            return Err(Refusal::UpdateRequired);
        }
        Self::read_io(handoff, entries).map_err(|_| Refusal::FolderUnreadable)
    }

    fn read_io(handoff: &Path, entries: &[FolderEntry]) -> io::Result<Self> {
        let handoff = canonical_directory(handoff)?;
        // Validate the entire handoff, even entries this version will not place.
        walk(&handoff, &mut |_, _| Ok(()))?;
        let mut prepared = Vec::new();
        let mut seen = HashSet::new();
        for entry in entries {
            let explicit = entry
                .to
                .as_ref()
                .map(|_| entry.destination().ok_or_else(invalid))
                .transpose()?;
            let folder = inside(&handoff, Path::new(&entry.path))?;
            let explicit_file = if matches!(explicit, Some(Destination::File(_))) {
                Some(only_file(&folder)?)
            } else {
                None
            };
            let Some((target, database)) = destination(&entry.id) else {
                continue;
            };
            if !seen.insert(target)
                || explicit
                    .is_some_and(|to| to.path() != target || database != explicit_file.is_some())
            {
                return Err(invalid());
            }
            if database {
                // Older handoffs used the installed database filename in the entry.
                let source = match explicit_file {
                    Some(source) => source,
                    None => {
                        let source = only_file(&folder)?;
                        if source != folder.join(target) {
                            return Err(invalid());
                        }
                        source
                    }
                };
                let meta = metadata(&source)?
                    .filter(Metadata::is_file)
                    .ok_or_else(invalid)?;
                prepared.push(PreparedEntry {
                    source,
                    target,
                    tree: vec![Node::File(PathBuf::new(), meta.len())],
                });
            } else {
                let mut tree = vec![Node::Directory(PathBuf::new())];
                walk(&folder, &mut |path, meta| {
                    let relative = path
                        .strip_prefix(&folder)
                        .map_err(|_| invalid())?
                        .to_owned();
                    tree.push(if meta.is_dir() {
                        Node::Directory(relative)
                    } else {
                        Node::File(relative, meta.len())
                    });
                    Ok(())
                })?;
                prepared.push(PreparedEntry {
                    source: folder,
                    target,
                    tree,
                });
            }
        }
        Ok(Self(prepared))
    }

    pub(super) fn store(&self) -> Option<&Path> {
        self.database("store.db")
    }

    pub(super) fn archive(&self) -> Option<&Path> {
        self.database("archive.db")
    }

    fn database(&self, name: &str) -> Option<&Path> {
        self.0
            .iter()
            .find(|entry| entry.target == name)
            .map(|entry| entry.source.as_path())
    }

    pub(super) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(super) fn needs_bytes(&self, parent: &Path) -> u64 {
        self.needs_bytes_with(parent, cortexkit_cow::clone_supported_between)
    }

    pub(super) fn needs_bytes_with(
        &self,
        parent: &Path,
        supports_clone: impl Fn(&Path, &Path) -> bool,
    ) -> u64 {
        let mut all_clone = true;
        let mut bytes = 0u64;
        for entry in &self.0 {
            for node in &entry.tree {
                if let Node::File(path, len) = node {
                    bytes = bytes.saturating_add(*len);
                    all_clone &= supports_clone(&join(&entry.source, path), parent);
                }
            }
        }
        if all_clone {
            // A cloned file takes space only where it changes. After the copy, the restore
            // closes the old work in the store, which rewrites a part of that file.
            bytes / 16
        } else {
            bytes
        }
    }

    pub(super) fn materialize(
        &self,
        dest: &Path,
        progress: &Progress,
        clone: bool,
    ) -> Result<(), Refusal> {
        let mut buffer = vec![0; 1024 * 1024];
        for entry in &self.0 {
            let target = dest.join(entry.target);
            for node in &entry.tree {
                match node {
                    Node::Directory(path) => {
                        create_private_dir(&join(&target, path)).map_err(destination_error)?
                    }
                    Node::File(path, _) => {
                        let source = join(&entry.source, path);
                        let dest = join(&target, path);
                        let mut input =
                            read_regular(&source).map_err(|_| Refusal::FolderUnreadable)?;
                        let cloned = clone
                            && cortexkit_cow::clone_private_file(&input, &dest)
                                .map_err(destination_error)?;
                        if cloned {
                            // Darwin's clone inherits source modes, including read-only modes.
                            #[cfg(unix)]
                            {
                                use std::os::unix::fs::PermissionsExt;
                                fs::set_permissions(&dest, fs::Permissions::from_mode(0o600))
                                    .map_err(destination_error)?;
                            }
                            open_existing_private_file(&dest).map_err(destination_error)?;
                            let len = input
                                .metadata()
                                .map_err(|_| Refusal::FolderUnreadable)?
                                .len();
                            progress.bytes.fetch_add(len, Ordering::Relaxed);
                            continue;
                        }
                        let mut output =
                            create_new_private_file(&dest).map_err(destination_error)?;
                        loop {
                            let n = input
                                .read(&mut buffer)
                                .map_err(|_| Refusal::FolderUnreadable)?;
                            if n == 0 {
                                break;
                            }
                            output.write_all(&buffer[..n]).map_err(destination_error)?;
                            progress.bytes.fetch_add(n as u64, Ordering::Relaxed);
                        }
                    }
                }
            }
        }
        Ok(())
    }
}

fn only_file(folder: &Path) -> io::Result<PathBuf> {
    let mut children = fs::read_dir(folder)?;
    let source = children.next().transpose()?.ok_or_else(invalid)?.path();
    if children.next().transpose()?.is_some() || !regular_exists(&source)? {
        return Err(invalid());
    }
    Ok(source)
}

fn inside(root: &Path, path: &Path) -> io::Result<PathBuf> {
    let path = path.to_str().ok_or_else(invalid)?;
    let mut resolved = root.to_owned();
    for part in path.split('/') {
        if matches!(part, "" | "." | "..") || part.contains(['\\', ':']) {
            return Err(invalid());
        }
        resolved.push(part);
        if !directory_exists(&resolved)? {
            return Err(invalid());
        }
    }
    Ok(resolved)
}

fn join(base: &Path, relative: &Path) -> PathBuf {
    if relative.as_os_str().is_empty() {
        base.to_owned()
    } else {
        base.join(relative)
    }
}

fn walk(root: &Path, visit: &mut impl FnMut(&Path, &Metadata) -> io::Result<()>) -> io::Result<()> {
    let mut directories = vec![root.to_owned()];
    while let Some(directory) = directories.pop() {
        for entry in fs::read_dir(directory)? {
            let path = entry?.path();
            let meta = metadata(&path)?.ok_or_else(invalid)?;
            visit(&path, &meta)?;
            if meta.is_dir() {
                directories.push(path);
            }
        }
    }
    Ok(())
}

fn read_regular(path: &Path) -> io::Result<File> {
    if !regular_exists(path)? {
        return Err(invalid());
    }
    let mut open = fs::OpenOptions::new();
    open.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        open.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    let file = open.open(path)?;
    if !file.metadata()?.is_file() {
        return Err(invalid());
    }
    Ok(file)
}

pub(super) fn sync_staging(root: &Path, progress: &Progress) -> io::Result<()> {
    let mut directories = vec![root.to_owned()];
    walk(root, &mut |path, meta| {
        if meta.is_dir() {
            directories.push(path.to_owned());
        } else {
            // SQLite created files during its open, so tighten those as well.
            write_out(&open_existing_private_file(path)?)?;
            progress.synced.fetch_add(1, Ordering::Relaxed);
        }
        Ok(())
    })?;
    #[cfg(unix)]
    for dir in directories.into_iter().rev() {
        write_out(&File::open(dir)?)?;
    }
    sync_dir(root.parent().ok_or_else(invalid)?)
}

/// Hands a file's data to the disk. On a Mac `sync_all` also empties the disk's own cache,
/// which takes minutes for a folder with many files; there the one `sync_dir` at the end of
/// `sync_staging` does that for all of them.
fn write_out(file: &File) -> io::Result<()> {
    #[cfg(target_os = "macos")]
    {
        use std::os::fd::AsRawFd;
        // SAFETY: the descriptor belongs to `file`, which outlives the call.
        if unsafe { libc::fsync(file.as_raw_fd()) } != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }
    #[cfg(not(target_os = "macos"))]
    file.sync_all()
}

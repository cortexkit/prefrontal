//! All traversal and mutations are relative to open directory handles. Checking
//! a path and later copying by pathname would still allow a substituted
//! ancestor symlink to redirect a read, merge, sentinel write, or cleanup.

use super::*;
use std::cell::RefCell;
use std::fs::File;
use std::io::{self, Read, Write};
use std::rc::Rc;

#[cfg(unix)]
mod unix;
#[cfg(all(test, target_os = "macos"))]
pub(super) use unix::MACOS_CLONE_ERRNO;
#[cfg(unix)]
use unix::*;
#[cfg(unix)]
pub(super) use unix::{copy_file, recorded_owner_execute};
#[cfg(windows)]
pub mod windows;
#[cfg(all(windows, test))]
pub(super) use windows::junction_for_test;
#[cfg(windows)]
pub(super) use windows::{copy_file, delete_open_windows_entry, recorded_owner_execute};

#[cfg(all(unix, test))]
mod provenance_tests;
#[cfg(all(windows, test))]
mod windows_tests;
#[cfg(windows)]
use windows::*;

mod artifact_directory;
pub use artifact_directory::ArtifactDirectory;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Directory,
    File,
    Symlink,
    #[cfg(windows)]
    Reparse(u32),
}

enum LinkCopy {
    Existing,
    Copied,
    #[cfg(windows)]
    Omitted(String),
}

#[derive(Clone, Copy)]
pub(crate) enum FileCopy<'a> {
    Merge,
    Refresh {
        digest: &'a str,
        size: u64,
        limit: u64,
    },
    Bounded {
        limit: u64,
        replace: bool,
    },
}

impl<'a> FileCopy<'a> {
    pub(super) fn for_hydration(limit: Option<u64>, refresh: Option<(&'a str, u64)>) -> Self {
        if let Some((digest, size)) = refresh {
            Self::Refresh {
                digest,
                size,
                limit: limit.unwrap_or(super::launch_hydration::LAUNCH_INPUT_FILE_CAP),
            }
        } else if let Some(limit) = limit {
            Self::Bounded {
                limit,
                replace: false,
            }
        } else {
            Self::Merge
        }
    }

    fn refresh(self) -> Option<(&'a str, u64)> {
        match self {
            Self::Refresh { digest, size, .. } => Some((digest, size)),
            _ => None,
        }
    }

    fn limit(self) -> Option<u64> {
        match self {
            Self::Bounded { limit, .. } | Self::Refresh { limit, .. } => Some(limit),
            Self::Merge => None,
        }
    }

    fn check_size(self, size: u64) -> io::Result<()> {
        if self.limit().is_some_and(|limit| size > limit) {
            return Err(io::Error::other(InputTooLarge(size)));
        }
        Ok(())
    }

    fn check_input_size(self, input: &File) -> io::Result<()> {
        if self.limit().is_some() {
            self.check_size(input.metadata()?.len())?;
        }
        Ok(())
    }

    fn copy_bytes(self, input: &mut File, output: &mut File) -> io::Result<u64> {
        let bytes = match self.limit() {
            Some(limit) => io::copy(&mut input.take(limit + 1), output)?,
            None => io::copy(input, output)?,
        };
        self.check_size(bytes)?;
        Ok(bytes)
    }

    fn replace(self) -> bool {
        matches!(
            self,
            Self::Refresh { .. } | Self::Bounded { replace: true, .. }
        )
    }
}

#[derive(Debug)]
struct InputTooLarge(u64);

impl std::fmt::Display for InputTooLarge {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} bytes", self.0)
    }
}

impl std::error::Error for InputTooLarge {}

pub(super) fn over_limit_size(error: &io::Error) -> Option<u64> {
    error
        .get_ref()?
        .downcast_ref::<InputTooLarge>()
        .map(|e| e.0)
}

fn file_copy_error(path: &Path, error: io::Error) -> io::Error {
    if over_limit_size(&error).is_some() {
        error
    } else {
        io::Error::new(error.kind(), format!("{}: {error}", path.display()))
    }
}

fn at_error(path: &Path, error: impl std::fmt::Display) -> io::Error {
    io::Error::other(format!("{}: {error}", path.display()))
}

fn entry_kind(parent: &File, name: &OsStr, path: &Path) -> io::Result<Option<Kind>> {
    let Some(stat) = stat(parent, name).map_err(|error| at_error(path, error))? else {
        return Ok(None);
    };
    stat.kind()
        .map(Some)
        .ok_or_else(|| at_error(path, "refusing special hydration file"))
}
pub(super) struct Root {
    path: PathBuf,
    directory: Rc<File>,
    parents: Option<RefCell<BTreeMap<PathBuf, Rc<File>>>>,
}

impl Root {
    pub(super) fn open(path: &Path) -> io::Result<Self> {
        let directory = open_root(path)?;
        Ok(Self {
            path: path.to_owned(),
            directory: Rc::new(directory),
            parents: None,
        })
    }

    /// A launch can keep parent handles pinned across its sorted copy list.
    /// Follow-up copies into a running worker's checkout don't opt in.
    pub(super) fn with_pinned_parents(mut self, enabled: bool) -> Self {
        self.parents = enabled.then(Default::default);
        self
    }

    pub(super) fn path(&self) -> &Path {
        &self.path
    }

    fn relative<'a>(&self, path: &'a Path) -> io::Result<&'a Path> {
        match path.strip_prefix(&self.path) {
            Ok(relative) => Ok(relative),
            Err(_) if !path.is_absolute() => Ok(path),
            Err(_) => Err(at_error(path, "hydration path escaped its trusted root")),
        }
    }

    pub(super) fn parent(&self, path: &Path, create: bool) -> io::Result<(Rc<File>, OsString)> {
        let relative = self.relative(path)?;
        let key = relative.parent();
        if let (Some(parents), Some(key), Some(name)) = (&self.parents, key, relative.file_name()) {
            if let Some(directory) = parents.borrow().get(key) {
                return Ok((directory.clone(), name.to_owned()));
            }
        }
        #[cfg(all(unix, test))]
        provenance_tests::PARENT_LOOKUPS.with(|count| count.set(count.get() + 1));
        let mut components = relative.components().peekable();
        let mut directory = self.directory.clone();
        let mut walked = self.path.clone();
        while let Some(component) = components.next() {
            match component {
                std::path::Component::CurDir => continue,
                std::path::Component::Normal(name) => {
                    walked.push(name);
                    if components.peek().is_none() {
                        if let (Some(parents), Some(key)) = (&self.parents, key) {
                            let mut parents = parents.borrow_mut();
                            // Bound open handles for launches that name many folders.
                            if parents.len() >= 32 {
                                parents.clear();
                            }
                            parents.insert(key.to_owned(), directory.clone());
                        }
                        return Ok((directory, name.to_owned()));
                    }
                    if create {
                        mkdir(&directory, name).map_err(|error| at_error(&walked, error))?;
                    }
                    directory = Rc::new(ancestor(&directory, name).map_err(|error| {
                        io::Error::new(
                            error.kind(),
                            format!(
                                "{}: refusing unsafe hydration ancestor: {error}",
                                walked.display()
                            ),
                        )
                    })?);
                }
                _ => return Err(at_error(path, "refusing non-relative hydration component")),
            }
        }
        Err(at_error(path, "hydration path has no leaf"))
    }

    fn directory(&self, path: &Path) -> io::Result<File> {
        if self.relative(path)?.as_os_str().is_empty() {
            return directory(&self.directory, OsStr::new("."), path);
        }
        let (parent, name) = self.parent(path, false)?;
        directory(&parent, &name, path)
    }
}

pub(super) fn kind(root: &Root, path: &Path) -> io::Result<Option<Kind>> {
    match root.parent(path, false) {
        Ok((directory, name)) => entry_kind(&directory, &name, path),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}
fn remove_at(parent: &File, name: &OsStr, path: &Path) -> io::Result<()> {
    match entry_kind(parent, name, path)? {
        None => Ok(()),
        Some(Kind::Directory) => remove_directory(parent, name, path),
        Some(_) => unlink(parent, name, false).map_err(|error| at_error(path, error)),
    }
}

fn remove_children(directory: &File, path: &Path) -> io::Result<()> {
    for name in names(directory)? {
        remove_at(directory, &name, &path.join(&name))?;
    }
    Ok(())
}

pub(super) fn remove(root: &Root, path: &Path) -> io::Result<()> {
    let (parent, name) = root.parent(path, false)?;
    remove_at(&parent, &name, path)
}

pub(super) fn remove_real_directory(root: &Root, path: &Path) -> io::Result<()> {
    let (parent, name) = match root.parent(path, false) {
        Ok(entry) => entry,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    if entry_kind(&parent, &name, path)?.is_none() {
        return Ok(());
    }
    remove_directory(&parent, &name, path)
}
fn temp_name(name: &OsStr) -> OsString {
    let mut temp = OsString::from(".");
    temp.push(name);
    temp.push(format!(
        ".hydrating-{}-{}",
        std::process::id(),
        next_hydrate_nonce()
    ));
    temp
}
struct CopyState<'a, 'b> {
    strategy: HydrationStrategy,
    /// Copy every entry and add none: no completion marker in each folder, and nested Git
    /// checkouts aren't left out.
    whole: bool,
    copied_leaves: Option<&'a mut BTreeSet<PathBuf>>,
    #[cfg(windows)]
    source_root: &'b Root,
    #[cfg(windows)]
    omissions: &'b mut Vec<HydrationOmission>,
    #[cfg(not(windows))]
    _omissions: &'b mut Vec<HydrationOmission>,
}

#[cfg(windows)]
impl CopyState<'_, '_> {
    fn omit(&mut self, source: &Path, reason: String) -> io::Result<()> {
        let relative = fingerprint_path(self.source_root.relative(source)?)?;
        self.omissions
            .push(HydrationOmission::new(relative, None, reason));
        Ok(())
    }
}

fn record_link_copy(
    outcome: LinkCopy,
    _source: &Path,
    destination: &Path,
    state: &mut CopyState<'_, '_>,
) -> io::Result<()> {
    match outcome {
        LinkCopy::Copied => {
            if let Some(leaves) = &mut state.copied_leaves {
                leaves.insert(destination.to_owned());
            }
        }
        LinkCopy::Existing => {}
        #[cfg(windows)]
        LinkCopy::Omitted(reason) => state.omit(_source, reason)?,
    }
    Ok(())
}

fn copy_children(
    src: &File,
    source: &Path,
    dst: &File,
    destination: &Path,
    state: &mut CopyState<'_, '_>,
) -> io::Result<()> {
    let mut errors = Vec::new();
    for name in names(src)? {
        if let Err(error) = copy_at(
            src,
            &name,
            &source.join(&name),
            dst,
            &name,
            &destination.join(&name),
            state,
            FileCopy::Merge,
            InspectCopy::No,
        ) {
            errors.push(error.to_string());
        }
    }
    if errors.is_empty() {
        Ok(())
    } else {
        Err(io::Error::other(errors.join("; ")))
    }
}

#[derive(Clone, Copy)]
pub(super) enum InspectCopy {
    No,
    Kind,
    Leaf,
}

pub(super) struct CopiedEntry {
    pub(super) kind: io::Result<Kind>,
    pub(super) leaf: Option<io::Result<CopiedLeaf>>,
}

pub(super) struct CopiedLeaf {
    pub(super) fingerprint: String,
    pub(super) inspection: Option<LeafInspection>,
}

fn inspect_copied_entry(
    parent: &File,
    name: &OsStr,
    path: &Path,
    inspect: InspectCopy,
) -> Option<CopiedEntry> {
    if matches!(inspect, InspectCopy::No) {
        return None;
    }
    let mut leaf = None;
    let kind = (|| {
        let info = stat(parent, name)
            .map_err(|error| at_error(path, error))?
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, path.display().to_string()))?;
        let kind = info
            .kind()
            .ok_or_else(|| at_error(path, "refusing special hydration file"))?;
        if matches!(inspect, InspectCopy::Leaf) {
            let label = match kind {
                Kind::File => Some("file"),
                Kind::Symlink => Some("symlink"),
                _ => None,
            };
            leaf = label.map(|label| {
                Ok(CopiedLeaf {
                    fingerprint: info.fingerprint(label)?,
                    inspection: inspect_leaf_at(parent, name, path, kind),
                })
            });
        }
        Ok(kind)
    })();
    Some(CopiedEntry { kind, leaf })
}

fn copy_at(
    src: &File,
    name: &OsStr,
    source: &Path,
    dst: &File,
    destination_name: &OsStr,
    destination: &Path,
    state: &mut CopyState<'_, '_>,
    mode: FileCopy<'_>,
    inspect: InspectCopy,
) -> io::Result<Option<CopiedEntry>> {
    let kind = entry_kind(src, name, source)?
        .ok_or_else(|| at_error(source, "hydration source vanished"))?;
    if mode.limit().is_some() && kind != Kind::File {
        return Err(at_error(source, "refusing non-regular hydration file"));
    }
    let outcome = || inspect_copied_entry(dst, destination_name, destination, inspect);
    match kind {
        Kind::File => {
            copy_file(
                src,
                name,
                source,
                dst,
                destination_name,
                destination,
                state.strategy,
                mode,
            )?;
            if let Some(leaves) = &mut state.copied_leaves {
                leaves.insert(destination.to_owned());
            }
            Ok(())
        }
        Kind::Symlink => {
            // Copy the link text, not its target; existing worker entries are untouched.
            let outcome = copy_symlink(src, name, source, dst, destination_name, destination)?;
            record_link_copy(outcome, source, destination, state)
        }
        Kind::Directory => {
            if !state.whole && (name == ".git" || name == "implementation-worktrees") {
                return Ok(outcome());
            }
            let input = directory(src, name, source)?;
            if !state.whole && stat(&input, OsStr::new(".git"))?.is_some() {
                return Ok(outcome());
            }
            match entry_kind(dst, destination_name, destination)? {
                Some(Kind::Directory) => {
                    let output = directory(dst, destination_name, destination)?;
                    copy_children(&input, source, &output, destination, state)
                }
                Some(_) => Err(at_error(
                    destination,
                    "refusing non-directory merge destination",
                )),
                None => {
                    let temp = temp_name(destination_name);
                    populate_directory(dst, &temp, destination_name, destination, |output| {
                        copy_children(&input, source, output, destination, state)?;
                        if state.whole {
                            return Ok(());
                        }
                        sentinel_at(output, destination)?;
                        if let Some(leaves) = &mut state.copied_leaves {
                            leaves.insert(destination.join(HYDRATION_SENTINEL));
                        }
                        Ok(())
                    })
                }
            }
        }
        #[cfg(windows)]
        Kind::Reparse(tag) => state.omit(
            source,
            format!(
                "not copied: a Windows reparse point (tag {tag:#x}) that is not a symbolic link"
            ),
        ),
    }?;
    Ok(outcome())
}

pub(super) fn copy(
    source_root: &Root,
    source: &Path,
    destination_root: &Root,
    destination: &Path,
    strategy: HydrationStrategy,
    copied_leaves: Option<&mut BTreeSet<PathBuf>>,
    mode: FileCopy<'_>,
    omissions: &mut Vec<HydrationOmission>,
) -> io::Result<()> {
    copy_with_outcome(
        source_root,
        source,
        destination_root,
        destination,
        strategy,
        copied_leaves,
        mode,
        omissions,
        InspectCopy::No,
    )
    .map(|_| ())
}

pub(super) fn copy_with_outcome(
    source_root: &Root,
    source: &Path,
    destination_root: &Root,
    destination: &Path,
    strategy: HydrationStrategy,
    copied_leaves: Option<&mut BTreeSet<PathBuf>>,
    mode: FileCopy<'_>,
    omissions: &mut Vec<HydrationOmission>,
    inspect: InspectCopy,
) -> io::Result<Option<CopiedEntry>> {
    if strategy == HydrationStrategy::None {
        return Ok(None);
    }
    let (src, name) = source_root.parent(source, false)?;
    // Classify before making destination parents so special source files have no effects.
    entry_kind(&src, &name, source)?;
    let (dst, destination_name) = destination_root.parent(destination, true)?;
    #[cfg(test)]
    BEFORE_COPY.with(|hook| {
        if let Some(hook) = hook.borrow_mut().take() {
            hook();
        }
    });
    copy_at(
        &src,
        &name,
        source,
        &dst,
        &destination_name,
        destination,
        &mut CopyState {
            strategy,
            whole: false,
            copied_leaves,
            #[cfg(windows)]
            source_root,
            #[cfg(windows)]
            omissions,
            #[cfg(not(windows))]
            _omissions: omissions,
        },
        mode,
        inspect,
    )
}

/// Copy a file, link or folder exactly as it is. The destination must not exist yet.
pub(super) fn copy_whole(
    source_root: &Root,
    source: &Path,
    destination_root: &Root,
    destination: &Path,
    strategy: HydrationStrategy,
    omissions: &mut Vec<HydrationOmission>,
) -> io::Result<()> {
    let (src, name) = source_root.parent(source, false)?;
    let (dst, destination_name) = destination_root.parent(destination, false)?;
    copy_at(
        &src,
        &name,
        source,
        &dst,
        &destination_name,
        destination,
        &mut CopyState {
            strategy,
            whole: true,
            copied_leaves: None,
            #[cfg(windows)]
            source_root,
            #[cfg(windows)]
            omissions,
            #[cfg(not(windows))]
            _omissions: omissions,
        },
        FileCopy::Merge,
        InspectCopy::No,
    )
    .map(drop)
}

#[cfg(test)]
thread_local! {
    pub(super) static BEFORE_COPY: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
}

fn sentinel_at(directory: &File, destination: &Path) -> io::Result<()> {
    let path = destination.join(HYDRATION_SENTINEL);
    match entry_kind(directory, OsStr::new(HYDRATION_SENTINEL), &path)? {
        Some(Kind::File) | None => {}
        Some(_) => return Err(at_error(&path, "refusing unsafe hydration sentinel")),
    }
    let mut file = sentinel_file(directory, OsStr::new(HYDRATION_SENTINEL), &path)?;
    file.set_len(0)?;
    file.write_all(b"complete\n")?;
    crate::tracked_io::credit(
        prefrontal_core::write_ledger::Domain::WorktreeHydration,
        "",
        9,
        0,
    );
    Ok(())
}

pub(super) fn sentinel(root: &Root, destination: &Path) -> io::Result<()> {
    sentinel_at(&root.directory(destination)?, destination)
}

pub(super) fn complete(root: &Root, destination: &Path) -> io::Result<bool> {
    let dir = root.directory(destination)?;
    match entry_kind(
        &dir,
        OsStr::new(HYDRATION_SENTINEL),
        &destination.join(HYDRATION_SENTINEL),
    )? {
        None => Ok(false),
        Some(Kind::File) => Ok(true),
        Some(_) => Err(at_error(
            &destination.join(HYDRATION_SENTINEL),
            "refusing unsafe hydration sentinel",
        )),
    }
}

pub(super) fn fingerprints(
    root: &Root,
    path: &Path,
    metadata: bool,
    output: &mut BTreeMap<String, String>,
) -> io::Result<()> {
    if root.relative(path)?.as_os_str().is_empty() {
        return fingerprints_at(
            &root.path,
            &root.directory,
            OsStr::new("."),
            path,
            metadata,
            output,
        );
    }
    let (parent, name) = match root.parent(path, false) {
        Ok(parent) => parent,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    fingerprints_at(&root.path, &parent, &name, path, metadata, output)
}

fn fingerprints_at(
    root: &Path,
    parent: &File,
    name: &OsStr,
    path: &Path,
    metadata: bool,
    output: &mut BTreeMap<String, String>,
) -> io::Result<()> {
    #[cfg(test)]
    HYDRATION_FINGERPRINT_IO.with(|io| io.borrow_mut().metadata_calls += 1);
    let Some(info) = stat(parent, name)? else {
        return Ok(());
    };
    let kind = match info.kind() {
        Some(Kind::Directory) => {
            let child = directory(parent, name, path)?;
            #[cfg(test)]
            HYDRATION_FINGERPRINT_WALKS.with(|walks| {
                *walks.borrow_mut().entry(path.to_owned()).or_default() += 1;
            });
            for name in names(&child)? {
                fingerprints_at(root, &child, &name, &path.join(&name), metadata, output)?;
            }
            return Ok(());
        }
        Some(Kind::File) => "file",
        Some(Kind::Symlink) => "symlink",
        #[cfg(windows)]
        Some(Kind::Reparse(_)) => return Ok(()),
        _ => return Err(at_error(path, "refusing special hydration file")),
    };
    let relative = fingerprint_path(
        path.strip_prefix(root)
            .map_err(|_| at_error(path, "hydrated path escaped the worktree"))?,
    )?;
    let fingerprint = if metadata {
        info.fingerprint(kind)?
    } else {
        String::new()
    };
    output.insert(relative, fingerprint);
    Ok(())
}

fn file_digest(file: File, limit: u64) -> Option<String> {
    let length = file.metadata().ok()?.len();
    if length > limit {
        return None;
    }
    let mut hasher = Sha256::new();
    let bytes = io::copy(&mut (&file).take(length), &mut hasher).ok()?;
    #[cfg(test)]
    HYDRATION_FINGERPRINT_IO.with(|io| {
        let mut io = io.borrow_mut();
        io.content_reads += 1;
        io.content_bytes += bytes;
    });
    if bytes != length || file.metadata().ok()?.len() != length {
        return None;
    }
    Some(format!("file:{}", hex_digest(&hasher.finalize().into())))
}

pub(super) fn digest(root: &Root, path: &Path, limit: u64) -> Option<String> {
    let (parent, name) = root.parent(path, false).ok()?;
    match entry_kind(&parent, &name, path).ok()?? {
        Kind::File => digest_file_at(&parent, &name, path, limit).map(|(digest, _)| digest),
        Kind::Symlink => {
            let target = link_target(&parent, &name).ok()?;
            Some(symlink_digest(platform::path_bytes(&target).ok()?))
        }
        Kind::Directory => None,
        #[cfg(windows)]
        Kind::Reparse(_) => None,
    }
}

fn digest_file_at(
    parent: &File,
    name: &OsStr,
    path: &Path,
    limit: u64,
) -> Option<(String, EntryInfo)> {
    let file = read_file(parent, name, path).ok()?;
    let length = file.metadata().ok()?.len();
    let digest = file_digest(file, limit)?;
    let info = stat(parent, name).ok()??;
    (info.kind()? == Kind::File && info.size().ok()? == length).then_some((digest, info))
}

fn symlink_digest(target: &[u8]) -> String {
    format!("symlink:{}", hex_digest(&sha256(target)))
}

#[derive(Clone)]
pub(super) struct LeafInspection {
    pub(super) digest: String,
    pub(super) stamp: Option<HydrationStamp>,
    pub(super) target: Option<Vec<u8>>,
}

pub(super) fn inspect_leaf(root: &Root, path: &Path) -> Option<LeafInspection> {
    let (parent, name) = root.parent(path, false).ok()?;
    inspect_leaf_at(
        &parent,
        &name,
        path,
        entry_kind(&parent, &name, path).ok()??,
    )
}

pub(super) fn regular_fingerprint(root: &Root, path: &Path) -> Option<String> {
    let (parent, name) = root.parent(path, false).ok()?;
    #[cfg(test)]
    HYDRATION_FINGERPRINT_IO.with(|io| io.borrow_mut().metadata_calls += 1);
    let info = stat(&parent, &name).ok()??;
    (info.kind()? == Kind::File)
        .then(|| info.fingerprint("file").ok())
        .flatten()
}

fn inspect_leaf_at(parent: &File, name: &OsStr, path: &Path, kind: Kind) -> Option<LeafInspection> {
    let (digest, stamp, target) = match kind {
        Kind::File => {
            // Reuse the metadata from the post-hash size check for the stamp.
            let (digest, info) = digest_file_at(parent, name, path, u64::MAX)?;
            (digest, info.stamp(false).ok(), None)
        }
        Kind::Symlink => {
            let target = link_target(parent, name).ok()?;
            let bytes = platform::path_bytes(&target).ok()?;
            let info = stat(parent, name).ok()??;
            if info.kind()? != Kind::Symlink {
                return None;
            }
            (
                symlink_digest(bytes),
                info.stamp(true).ok(),
                Some(bytes.to_vec()),
            )
        }
        Kind::Directory => return None,
        #[cfg(windows)]
        Kind::Reparse(_) => return None,
    };
    Some(LeafInspection {
        digest,
        stamp,
        target,
    })
}

#[cfg(unix)]
pub(super) fn leaf_fingerprint(root: &Root, path: &Path) -> Option<String> {
    let mut leaves = BTreeMap::new();
    fingerprints(root, path, true, &mut leaves).ok()?;
    leaves.remove(&fingerprint_path(root.relative(path).ok()?).ok()?)
}

#[cfg(windows)]
pub(super) fn leaf_fingerprint(root: &Root, path: &Path) -> Option<String> {
    let (parent, name) = root.parent(path, false).ok()?;
    #[cfg(test)]
    HYDRATION_FINGERPRINT_IO.with(|io| io.borrow_mut().metadata_calls += 1);
    let info = stat(&parent, &name).ok()??;
    match info.kind()? {
        Kind::File => info.fingerprint("file").ok(),
        Kind::Symlink => info.fingerprint("symlink").ok(),
        _ => None,
    }
}

pub(super) fn fingerprint_path(path: &Path) -> io::Result<String> {
    #[cfg(unix)]
    let text = path.to_string_lossy();
    #[cfg(windows)]
    let text = path
        .to_str()
        .ok_or_else(|| at_error(path, "the path is not valid Unicode, so Git cannot name it"))?;
    Ok(prefrontal_process::git_relative_key(&text).into_owned())
}

#[cfg(windows)]
pub(super) fn read_leaf_link(root: &Root, path: &Path) -> io::Result<Vec<u8>> {
    let (parent, name) = root.parent(path, false)?;
    let target = link_target(&parent, &name)?;
    Ok(platform::path_bytes(&target)?.to_vec())
}

pub(super) fn payload(root: &Root, path: &Path, files: &mut Vec<(u64, PathBuf)>) -> io::Result<()> {
    if root.relative(path)?.as_os_str().is_empty() {
        return payload_at(&root.directory, OsStr::new("."), path, files);
    }
    let (parent, name) = root.parent(path, false)?;
    payload_at(&parent, &name, path, files)
}

fn payload_at(
    parent: &File,
    name: &OsStr,
    path: &Path,
    files: &mut Vec<(u64, PathBuf)>,
) -> io::Result<()> {
    let Some(info) = stat(parent, name)? else {
        return Ok(());
    };
    match info.kind() {
        Some(Kind::Directory) => {
            let child = directory(parent, name, path)?;
            for name in names(&child)? {
                payload_at(&child, &name, &path.join(&name), files)?;
            }
        }
        Some(Kind::File) => files.push((info.size()?, path.to_owned())),
        _ => {}
    }
    Ok(())
}

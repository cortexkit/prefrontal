use super::package::{Marker, Wanted, PACKAGE_MARKER};
use super::{
    content_hash, digest, folders_kept, notice, Bundle, Entry, File, Sources, CONFLICT,
    FOLDER_UNUSABLE, MARKER, REPLACED,
};
use crate::catalog_generation::CatalogRefusal;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

pub(super) const CACHE_BYTES: u64 = 64 * 1024 * 1024;

#[derive(Serialize, Deserialize)]
pub(super) struct Receipt {
    folder: String,
    pub(super) paths: Vec<(String, String)>,
}

impl Receipt {
    fn of(bundle: &Bundle) -> Self {
        Self {
            folder: bundle.folder.clone(),
            paths: bundle
                .files
                .iter()
                .map(|file| (file.path.clone(), file.mode.clone()))
                .collect(),
        }
    }
}

fn invalid() -> io::Error {
    io::ErrorKind::InvalidData.into()
}

fn reject_reparse_point(_metadata: &fs::Metadata) -> io::Result<()> {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        use windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT;
        if _metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return Err(invalid());
        }
    }
    Ok(())
}

pub(super) fn entry_metadata(path: &Path) -> io::Result<fs::Metadata> {
    let metadata = fs::symlink_metadata(path)?;
    reject_reparse_point(&metadata)?;
    Ok(metadata)
}

pub(super) fn read_limited_with_metadata(
    path: &Path,
    max: u64,
) -> io::Result<(Vec<u8>, fs::Metadata)> {
    if !entry_metadata(path)?.is_file() {
        return Err(invalid());
    }
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        // A replaced file must not redirect the read or block it on a pipe.
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::Storage::FileSystem::FILE_FLAG_OPEN_REPARSE_POINT;
        options.custom_flags(FILE_FLAG_OPEN_REPARSE_POINT);
    }
    let file = options.open(path)?;
    let metadata = file.metadata()?;
    reject_reparse_point(&metadata)?;
    if !metadata.is_file() || metadata.len() > max {
        return Err(invalid());
    }
    let mut bytes = Vec::new();
    file.take(max + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > max {
        return Err(invalid());
    }
    Ok((bytes, metadata))
}

fn read_limited(path: &Path, max: u64) -> io::Result<Vec<u8>> {
    read_limited_with_metadata(path, max).map(|(bytes, _)| bytes)
}

fn read_record(path: &Path) -> Option<Marker> {
    let marker: Marker = serde_json::from_slice(&read_limited(path, 1024).ok()?).ok()?;
    marker.valid().then_some(marker)
}

/// The marker of a folder Prefrontal placed. A folder with both kinds of marker
/// names no single source, so it counts as someone else's.
pub fn read_marker(dir: &Path) -> Option<Marker> {
    if !entry_metadata(dir).ok()?.is_dir() {
        return None;
    }
    let read =
        |name| read_record(&dir.join(name)).filter(|marker: &Marker| marker.file_name() == name);
    match (read(MARKER), read(PACKAGE_MARKER)) {
        (Some(marker), None) | (None, Some(marker)) => Some(marker),
        _ => None,
    }
}

/// Whether a skill's file can be placed. No source may bring a file that would
/// pass for Prefrontal's own marker.
pub(super) fn placeable(path: &str) -> bool {
    if path.split('/').next().is_some_and(|part| {
        [MARKER, PACKAGE_MARKER]
            .iter()
            .any(|marker| part.eq_ignore_ascii_case(marker))
    }) {
        return false;
    }
    #[cfg(windows)]
    if path.contains(['\\', ':']) || path.split('/').any(reserved_on_windows) {
        return false;
    }
    true
}

/// Windows drops a trailing dot or space, and opens a device for these names
/// whatever extension follows.
#[cfg(any(windows, test))]
pub(super) fn reserved_on_windows(part: &str) -> bool {
    let stem = part.split('.').next().unwrap_or_default().trim_end();
    let numbered = |device: &str| {
        stem.len() == 4
            && stem
                .get(..3)
                .is_some_and(|name| name.eq_ignore_ascii_case(device))
            && matches!(stem.as_bytes()[3], b'1'..=b'9')
    };
    part.ends_with(['.', ' '])
        || ["con", "prn", "aux", "nul"]
            .iter()
            .any(|device| stem.eq_ignore_ascii_case(device))
        || numbered("com")
        || numbered("lpt")
}

fn read_cached(root: &Path, receipt: Receipt) -> io::Result<Bundle> {
    if !fs::symlink_metadata(root)?.is_dir() {
        return Err(invalid());
    }
    let mut remaining = CACHE_BYTES;
    let mut files = Vec::with_capacity(receipt.paths.len());
    for (path, mode) in receipt.paths {
        super::supported(&path, &mode).map_err(|_| invalid())?;
        if !placeable(&path) {
            return Err(invalid());
        }
        let mut disk = root.to_path_buf();
        let mut components = path.split('/').peekable();
        while let Some(part) = components.next() {
            disk.push(part);
            if components.peek().is_some() && !fs::symlink_metadata(&disk)?.is_dir() {
                return Err(invalid());
            }
        }
        let bytes = read_limited(&disk, remaining)?;
        remaining -= bytes.len() as u64;
        files.push(File { path, mode, bytes });
    }
    if !files.iter().any(|file| file.path == "SKILL.md") {
        return Err(invalid());
    }
    Ok(Bundle {
        folder: receipt.folder,
        files,
    })
}

fn write_files(root: &Path, bundle: &Bundle) -> io::Result<()> {
    for file in &bundle.files {
        if !placeable(&file.path) {
            return Err(invalid());
        }
        let path = root.join(&file.path);
        fs::create_dir_all(path.parent().ok_or_else(invalid)?)?;
        let mut out = OpenOptions::new().write(true).create_new(true).open(path)?;
        out.write_all(&file.bytes)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = if file.mode == "100755" { 0o755 } else { 0o644 };
            out.set_permissions(fs::Permissions::from_mode(mode))?;
        }
    }
    Ok(())
}

/// The shared skills folder in `home`, created if it's missing, or why it can't
/// be used. A link to a folder counts, because people keep this folder in a
/// repository of their own.
fn skills_folder(home: &Path) -> Result<PathBuf, String> {
    let parent = home.join(".agents");
    let skills = parent.join("skills");
    let exists = |error: &io::Error| error.kind() == io::ErrorKind::AlreadyExists;
    // If the parent exists and isn't a folder, creating the folder in it says so.
    if let Err(error) = fs::create_dir(parent) {
        if !exists(&error) {
            return Err(error.to_string());
        }
    }
    match fs::create_dir(&skills) {
        Err(error) if exists(&error) => match fs::metadata(&skills) {
            Ok(metadata) if metadata.is_dir() => Ok(skills),
            Ok(_) => Err("it is a file, not a folder".into()),
            Err(error) => Err(error.to_string()),
        },
        Err(error) => Err(error.to_string()),
        Ok(()) => Ok(skills),
    }
}

impl Sources {
    pub fn has_placement_records(&self) -> bool {
        self.data.join("placed").is_dir()
    }

    pub(super) fn scratch(&self) -> io::Result<tempfile::TempDir> {
        let root = self.data.join("scratch");
        fs::create_dir_all(&root)?;
        tempfile::Builder::new()
            .prefix("github-skill-")
            .tempdir_in(root)
    }

    pub(super) fn receipt_path(&self, marker: &Marker) -> PathBuf {
        let key = digest(&serde_json::to_vec(marker).expect("marker serializes"));
        self.data.join("checked").join(key)
    }

    pub(super) fn read_receipt(&self, marker: &Marker) -> Option<Receipt> {
        serde_json::from_slice(&read_limited(&self.receipt_path(marker), 8 * 1024 * 1024).ok()?)
            .ok()
    }

    pub fn cached(&self, entry: &Entry) -> Option<Bundle> {
        let bundle = read_cached(
            &self.cache_path(entry),
            self.read_receipt(&Marker::Github(entry.clone()))?,
        )
        .ok()?;
        (content_hash(&bundle.files).ok()? == entry.content_sha256()).then_some(bundle)
    }

    pub(super) fn save(&self, entry: &Entry, bundle: &Bundle) -> io::Result<()> {
        let path = self.cache_path(entry);
        let content = path.parent().expect("hash has a parent");
        fs::create_dir_all(content)?;
        let staged = tempfile::tempdir_in(content)?;
        write_files(staged.path(), bundle)?;
        match rename_exclusive(staged.path(), &path) {
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                let intact = read_cached(&path, Receipt::of(bundle))
                    .ok()
                    .and_then(|kept| content_hash(&kept.files).ok())
                    .is_some_and(|hash| hash == entry.content_sha256());
                if !intact {
                    replace_damaged(content, staged.path(), &path)?;
                }
            }
            result => result?,
        }
        self.save_receipt(&Marker::Github(entry.clone()), bundle)
    }

    fn save_receipt(&self, marker: &Marker, bundle: &Bundle) -> io::Result<()> {
        let receipt = Receipt::of(bundle);
        let path = self.receipt_path(marker);
        let parent = path.parent().expect("receipt has a parent");
        fs::create_dir_all(parent)?;
        let mut staged = tempfile::NamedTempFile::new_in(parent)?;
        serde_json::to_writer(&mut staged, &receipt)?;
        staged.persist(path)?;
        Ok(())
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn reconcile(&self, wanted: &[&Entry]) -> BTreeMap<String, CatalogRefusal> {
        let wanted: Vec<_> = wanted
            .iter()
            .map(|&entry| Wanted::Github(entry.clone()))
            .collect();
        let locked = wanted.iter().map(|entry| entry.name().to_owned()).collect();
        self.reconcile_locked(&wanted, &locked)
    }

    /// Bring the shared skills folder in line with the install set. The reply
    /// names every wanted skill that doesn't have its folder, and why.
    ///
    /// `locked` names the skills that keep their folder although `wanted`
    /// doesn't list them, because an install set that waits here does.
    pub fn reconcile_locked(
        &self,
        wanted: &[Wanted],
        locked: &BTreeSet<String>,
    ) -> BTreeMap<String, CatalogRefusal> {
        let mut failures = BTreeMap::new();
        let placed = self.data.join("placed");
        if wanted.is_empty() && !placed.is_dir() {
            return failures;
        }
        let skills = match self.home.as_deref().map(skills_folder) {
            Some(Ok(skills)) if fs::create_dir_all(&placed).is_ok() => skills,
            unusable => {
                for entry in wanted {
                    let failure = match &unusable {
                        Some(Err(reason)) => entry.folder_unusable(reason),
                        // There is no home, or Prefrontal's own records can't be kept.
                        _ => entry.refusal(CONFLICT),
                    };
                    notice(&failure);
                    failures.insert(entry.name().into(), failure);
                }
                return failures;
            }
        };
        remove_abandoned(&skills);
        // Folders this computer placed whose skill is gone. A wanted skill of
        // the same name takes such a folder over in one swap; the rest is removed.
        let mut released = BTreeMap::new();
        if let Ok(records) = fs::read_dir(&placed) {
            for record in records.flatten() {
                let Some(marker) = read_record(&record.path()) else {
                    continue;
                };
                let kept = locked.contains(marker.name())
                    || wanted.iter().any(|entry| entry.name() == marker.name());
                if record.file_name() == marker.folder() && !kept {
                    released.insert(marker.folder().to_owned(), marker);
                }
            }
        }
        // Packages come first: a package takes its folder from a GitHub skill.
        let (packages, github): (Vec<_>, Vec<_>) = wanted
            .iter()
            .partition(|entry| matches!(entry, Wanted::Package(_)));
        let sources = self.for_one_run();
        let mut owners = BTreeMap::<&str, &str>::new();
        for entry in packages.into_iter().chain(github) {
            if let (Wanted::Github(_), Some(&package)) = (entry, owners.get(entry.folder())) {
                let mut replaced = entry.refusal(REPLACED);
                replaced.detail["replaced_by"] = package.into();
                failures.insert(entry.name().into(), replaced);
                continue;
            }
            let placed = sources.place(&skills, &placed, entry, locked, &released);
            if matches!(entry, Wanted::Package(_)) {
                match &placed {
                    Ok(()) => {
                        owners.insert(entry.folder(), entry.name());
                    }
                    // The package keeps its claim on a folder it can't have:
                    // Prefrontal serves its text from the cached archive. It has
                    // no claim if its own files can't be placed.
                    Err(error) if [CONFLICT, FOLDER_UNUSABLE].contains(&error.code.as_str()) => {
                        owners.entry(entry.folder()).or_insert(entry.name());
                    }
                    Err(_) => {}
                }
            }
            if let Err(error) = placed {
                failures.insert(entry.name().into(), error);
            }
        }
        for (folder, marker) in released {
            let target = skills.join(&folder);
            let record = placed.join(&folder);
            if read_record(&record).as_ref() != Some(&marker) {
                continue;
            }
            let result = (|| {
                // A folder someone changed is theirs from now on, so only the
                // record goes.
                if self.still_placed(&target, &marker) {
                    let previous = move_owned(self, &target, &marker)?;
                    report_kept(previous.discard(self, &[&marker]));
                }
                fs::remove_file(&record).map_err(NotPlaced::from)
            })();
            if let Err(error) = result {
                failures
                    .entry(marker.name().into())
                    .or_insert_with(|| folders_kept(marker.refusal(CONFLICT), &error.kept));
            }
        }
        for error in failures.values() {
            notice(error);
        }
        // A nonempty directory still holds records for locked skills or removals to retry.
        let _ = fs::remove_dir(placed);
        failures
    }

    fn place(
        &self,
        skills: &Path,
        placed: &Path,
        entry: &Wanted,
        locked: &BTreeSet<String>,
        released: &BTreeMap<String, Marker>,
    ) -> Result<(), CatalogRefusal> {
        let conflict = || entry.refusal(CONFLICT);
        if !placeable(entry.folder()) {
            return Err(entry.refusal(match entry {
                Wanted::Github(_) => "skill_source_unsupported",
                Wanted::Package(_) => "skill_package_unsupported",
            }));
        }
        let target = skills.join(entry.folder());
        let record = placed.join(entry.folder());
        let recorded = read_record(&record);
        let existing = match fs::symlink_metadata(&target) {
            Ok(_) => {
                // Someone can copy a placed folder to another name, marker and
                // all, to write a skill of their own from it.
                let marker = read_marker(&target)
                    .filter(|marker| marker.folder() == entry.folder())
                    .ok_or_else(conflict)?;
                let ours = marker.name() == entry.name()
                    || released.get(entry.folder()) == Some(&marker)
                    || matches!((entry, &marker), (Wanted::Package(_), Marker::Github(_))
                        if locked.contains(marker.name()) || recorded.as_ref() == Some(&marker));
                if !ours {
                    return Err(conflict());
                }
                Some(marker)
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(_) => return Err(conflict()),
        };
        if existing
            .as_ref()
            .is_some_and(|marker| entry.is_placed_as(marker) && recorded.as_ref() == Some(marker))
        {
            return Ok(());
        }
        let (marker, bundle) = match entry {
            Wanted::Github(github) => (
                Marker::Github(github.clone()),
                self.checked_in_pass(github)?,
            ),
            Wanted::Package(package) => {
                let (marker, bundle) = package.bundle()?;
                // Hosts without executable bits read the modes from here.
                self.save_receipt(&marker, &bundle)
                    .map_err(|_| conflict())?;
                (marker, bundle)
            }
        };
        // This comes after the files are at hand: hosts without executable bits
        // need the receipt saved with them.
        if existing
            .as_ref()
            .is_some_and(|marker| !self.still_placed(&target, marker))
        {
            return Err(entry.folder_changed());
        }
        let staged = staging(skills).map_err(|error| {
            // This error adds the path of the new folder to the system's words.
            let error = error.to_string();
            let reason = error.split(" at path ").next().unwrap_or(&error);
            entry.folder_unusable(reason)
        })?;
        install_bundle(
            self,
            &staged,
            &target,
            &marker,
            existing.as_ref(),
            &bundle,
            &record,
        )
        .map_err(|error| folders_kept(conflict(), &error.kept))
    }
}

/// Folders being written, next to their target so that one rename puts them in
/// place. Skill discovery leaves them out.
pub(crate) const STAGED_PREFIX: &str = ".prefrontal-staged-";
const ABANDONED_AFTER: Duration = Duration::from_secs(60 * 60);

fn staging(skills: &Path) -> io::Result<tempfile::TempDir> {
    tempfile::Builder::new()
        .prefix(STAGED_PREFIX)
        .tempdir_in(skills)
}

/// A folder beside the skills that no clean-up removes, not even after a crash.
/// During an update it holds what is about to change places, because until that
/// is checked it can be a folder someone has just edited. The skill lies one level
/// down, so that discovery doesn't take it for another skill.
struct Kept {
    root: PathBuf,
}

const KEPT_PREFIX: &str = "kept-";

impl Kept {
    fn beside(target: &Path) -> io::Result<Self> {
        let skills = target.parent().ok_or_else(invalid)?;
        let folder = target.file_name().ok_or_else(invalid)?.to_string_lossy();
        let root = tempfile::Builder::new()
            .prefix(&format!("{KEPT_PREFIX}{folder}-"))
            .tempdir_in(skills)?
            .keep();
        Ok(Self { root })
    }

    fn skill(&self) -> PathBuf {
        self.root.join("skill")
    }

    /// Delete the folder if it is empty or holds an unchanged version of one of
    /// `installed`. Anything else is someone's work: it stays, and its path is
    /// returned.
    fn discard(self, sources: &Sources, installed: &[&Marker]) -> Option<PathBuf> {
        let skill = self.skill();
        if fs::symlink_metadata(&skill).is_err_and(|error| error.kind() == io::ErrorKind::NotFound)
        {
            let _ = fs::remove_dir(&self.root);
            return None;
        }
        if installed
            .iter()
            .any(|marker| sources.still_placed(&skill, marker))
        {
            let _ = fs::remove_dir_all(&self.root);
            return None;
        }
        Some(self.root)
    }
}

/// A skill didn't get its folder. `kept` are the folders that stay beside it.
struct NotPlaced {
    kept: Vec<PathBuf>,
}

impl From<io::Error> for NotPlaced {
    fn from(_: io::Error) -> Self {
        Self { kept: Vec::new() }
    }
}

/// The skill has its new folder, and a late change to the old one was kept.
fn report_kept(kept: Option<PathBuf>) {
    if let Some(kept) = kept {
        tracing::warn!(kept = %kept.display(), "a skill's old folder was changed during its update and is kept");
    }
}

/// Remove what a process that ended while it placed a skill left behind.
fn remove_abandoned(skills: &Path) {
    for entry in fs::read_dir(skills).into_iter().flatten().flatten() {
        let ours = entry
            .file_name()
            .to_str()
            .is_some_and(|name| name.starts_with(STAGED_PREFIX));
        // A younger folder can belong to a Prefrontal that is still writing it.
        let abandoned = ours
            && entry_metadata(&entry.path()).is_ok_and(|metadata| {
                metadata.is_dir()
                    && metadata
                        .modified()
                        .ok()
                        .and_then(|modified| modified.elapsed().ok())
                        .is_some_and(|age| age > ABANDONED_AFTER)
            });
        if abandoned {
            let _ = fs::remove_dir_all(entry.path());
        }
    }
}

fn install_bundle(
    sources: &Sources,
    staged: &tempfile::TempDir,
    target: &Path,
    marker: &Marker,
    existing: Option<&Marker>,
    bundle: &Bundle,
    record: &Path,
) -> Result<(), NotPlaced> {
    write_files(staged.path(), bundle)?;
    let bytes = serde_json::to_vec(marker).map_err(io::Error::from)?;
    fs::write(staged.path().join(marker.file_name()), &bytes)?;
    let mut receipt = tempfile::NamedTempFile::new_in(record.parent().ok_or_else(invalid)?)?;
    receipt.write_all(&bytes)?;

    let new = Kept::beside(target)?;
    let placed = fs::rename(staged.path(), new.skill())
        .map_err(NotPlaced::from)
        .and_then(|()| put_in_place(sources, &new, target, existing))
        .and_then(|()| match receipt.persist(record) {
            Ok(_) => Ok(()),
            Err(error) => Err(error.error.into()),
        });
    let installed: Vec<_> = [marker].into_iter().chain(existing).collect();
    let kept = new.discard(sources, &installed);
    match placed {
        Ok(()) => {
            report_kept(kept);
            Ok(())
        }
        Err(mut error) => {
            error.kept.extend(kept);
            Err(error)
        }
    }
}

/// Give the finished folder in `new` its name. Afterwards `new` holds the old
/// folder if this system can exchange the two, and nothing otherwise.
fn put_in_place(
    sources: &Sources,
    new: &Kept,
    target: &Path,
    existing: Option<&Marker>,
) -> Result<(), NotPlaced> {
    let Some(old) = existing else {
        return Ok(rename_exclusive(&new.skill(), target)?);
    };
    if swap_owned(sources, &new.skill(), target, old)? {
        return Ok(());
    }
    let previous = move_owned(sources, target, old)?;
    if rename_exclusive(&new.skill(), target).is_err() {
        return Err(restore(sources, target, previous, old));
    }
    report_kept(previous.discard(sources, &[old]));
    Ok(())
}

#[cfg(test)]
thread_local! {
    static BEFORE_EXCHANGE: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
    static AFTER_EXCHANGE: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

/// Run `hook` once in this thread's next folder swap, after the old folder was checked and
/// before the two are exchanged. Another process can still replace the folder then.
#[cfg(test)]
pub(super) fn set_before_exchange_hook_for_test(hook: impl FnOnce() + 'static) {
    BEFORE_EXCHANGE.set(Some(Box::new(hook)));
}

#[cfg(test)]
fn run_before_exchange_hook_for_test() {
    if let Some(hook) = BEFORE_EXCHANGE.take() {
        hook();
    }
}

/// The same right after the exchange, before the old folder is checked again.
#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
pub(super) fn set_after_exchange_hook_for_test(hook: impl FnOnce() + 'static) {
    AFTER_EXCHANGE.set(Some(Box::new(hook)));
}

/// Exchange the staged folder with the old one in a single step, so that a crash
/// leaves one or the other. `false` when this system can't: the caller then moves
/// the old folder aside first, and the next pass repairs a crash in between.
fn swap_owned(sources: &Sources, staged: &Path, target: &Path, old: &Marker) -> io::Result<bool> {
    if read_marker(target).as_ref() != Some(old) {
        return Err(invalid());
    }
    #[cfg(test)]
    run_before_exchange_hook_for_test();
    if exchange(staged, target).is_err() {
        return Ok(false);
    }
    #[cfg(test)]
    if let Some(hook) = AFTER_EXCHANGE.take() {
        hook();
    }
    if sources.still_placed(staged, old) {
        return Ok(true);
    }
    // Someone replaced or changed the folder in the meantime. Give theirs back.
    exchange(staged, target)?;
    Err(invalid())
}

/// Puts the staged copy of a cached skill in the place of a damaged one, in a
/// single step where the system can exchange two folders. Elsewhere a reader can
/// find no copy for a moment, and then fetches the skill, but never a part of one.
fn replace_damaged(content: &Path, staged: &Path, path: &Path) -> io::Result<()> {
    if exchange(staged, path).is_ok() {
        return Ok(());
    }
    let aside = tempfile::tempdir_in(content)?;
    fs::rename(path, aside.path().join("damaged"))?;
    match rename_exclusive(staged, path) {
        // Another process put its copy there first.
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => Ok(()),
        result => result,
    }
}

fn move_owned(sources: &Sources, target: &Path, marker: &Marker) -> Result<Kept, NotPlaced> {
    if read_marker(target).as_ref() != Some(marker) {
        return Err(invalid().into());
    }
    let previous = Kept::beside(target)?;
    if let Err(error) = fs::rename(target, previous.skill()) {
        previous.discard(sources, &[]);
        return Err(error.into());
    }
    if !sources.still_placed(&previous.skill(), marker) {
        return Err(restore(sources, target, previous, marker));
    }
    Ok(previous)
}

/// Give the old folder its name back. If a different folder appeared there during
/// the update, both stay.
fn restore(sources: &Sources, target: &Path, previous: Kept, marker: &Marker) -> NotPlaced {
    let _ = rename_exclusive(&previous.skill(), target);
    NotPlaced {
        kept: previous.discard(sources, &[marker]).into_iter().collect(),
    }
}

#[cfg(target_os = "linux")]
fn rename_with(from: &Path, to: &Path, flags: libc::c_uint) -> io::Result<()> {
    let (from, to) = (c_path(from)?, c_path(to)?);
    // Both paths are owned, NUL-terminated strings for the duration of the call.
    let result = unsafe {
        libc::renameat2(
            libc::AT_FDCWD,
            from.as_ptr(),
            libc::AT_FDCWD,
            to.as_ptr(),
            flags,
        )
    };
    if result == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[cfg(target_os = "macos")]
fn rename_with(from: &Path, to: &Path, flags: libc::c_uint) -> io::Result<()> {
    let (from, to) = (c_path(from)?, c_path(to)?);
    // Both paths are owned, NUL-terminated strings for the duration of the call.
    let result = unsafe {
        libc::renameatx_np(
            libc::AT_FDCWD,
            from.as_ptr(),
            libc::AT_FDCWD,
            to.as_ptr(),
            flags,
        )
    };
    if result == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn c_path(path: &Path) -> io::Result<std::ffi::CString> {
    use std::os::unix::ffi::OsStrExt;
    Ok(std::ffi::CString::new(path.as_os_str().as_bytes())?)
}

#[cfg(target_os = "linux")]
fn rename_exclusive(from: &Path, to: &Path) -> io::Result<()> {
    rename_with(from, to, libc::RENAME_NOREPLACE)
}

#[cfg(target_os = "macos")]
fn rename_exclusive(from: &Path, to: &Path) -> io::Result<()> {
    rename_with(from, to, libc::RENAME_EXCL)
}

#[cfg(target_os = "linux")]
fn exchange(one: &Path, other: &Path) -> io::Result<()> {
    rename_with(one, other, libc::RENAME_EXCHANGE)
}

#[cfg(target_os = "macos")]
fn exchange(one: &Path, other: &Path) -> io::Result<()> {
    rename_with(one, other, libc::RENAME_SWAP)
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn exchange(_one: &Path, _other: &Path) -> io::Result<()> {
    Err(io::ErrorKind::Unsupported.into())
}

#[cfg(windows)]
fn rename_exclusive(from: &Path, to: &Path) -> io::Result<()> {
    use std::os::windows::ffi::OsStrExt;
    let wide = |path: &Path| {
        path.as_os_str()
            .encode_wide()
            .chain([0])
            .collect::<Vec<_>>()
    };
    // MoveFileExW's zero flags refuse an existing destination.
    if unsafe {
        windows_sys::Win32::Storage::FileSystem::MoveFileExW(
            wide(from).as_ptr(),
            wide(to).as_ptr(),
            0,
        )
    } != 0
    {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[cfg(not(any(windows, target_os = "linux", target_os = "macos")))]
fn rename_exclusive(_from: &Path, _to: &Path) -> io::Result<()> {
    Err(io::ErrorKind::Unsupported.into())
}

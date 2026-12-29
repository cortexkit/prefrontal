//! Take documents back out of the primary checkout when the settlement that published them
//! fails. Nobody else holds these files still: an editor may save at the same path meanwhile,
//! and Git keeps no copy of them. So only the published file itself is ever deleted, and every
//! other version stays on disk under some name.

#[cfg(windows)]
use super::windows::{delete_backup, take_back_at, ReplacementBackup};
use super::{content_hash, file_identity, is_script, script_is_executable, unchanged};
#[cfg(unix)]
use super::{
    copy_temp_name, inspect_child, is_launch_version, parent, rename_exchange, rename_noreplace,
    rename_noreplace_between, unlink_at,
};
use crate::worktree::platform::FileIdentity;
use std::ffi::{OsStr, OsString};
use std::fs::File;

#[cfg(unix)]
pub(super) struct ReplacementBackup {
    name: OsString,
    launch_hash: String,
    size_cap: usize,
    displaced_at: std::time::Instant,
}

#[cfg(unix)]
impl ReplacementBackup {
    pub(super) fn new(name: &OsStr, launch_hash: &str, size_cap: usize) -> Self {
        Self {
            name: name.into(),
            launch_hash: launch_hash.into(),
            size_cap,
            displaced_at: std::time::Instant::now(),
        }
    }

    pub(super) fn unchanged(&self, directory: &File) -> bool {
        use std::io::Read;
        (|| {
            let previous = inspect_child(directory, &self.name)?;
            let metadata = previous.metadata()?;
            if !metadata.is_file() {
                return Ok(false);
            }
            let mut bytes = Vec::new();
            previous
                .take(self.size_cap as u64 + 1)
                .read_to_end(&mut bytes)?;
            Ok::<_, std::io::Error>(is_launch_version(
                &self.launch_hash,
                &bytes,
                script_is_executable(&metadata),
            ))
        })()
        .unwrap_or(false)
    }
}

/// One file a settlement put at `name` in `directory`.
pub(super) struct PublishedDoc {
    pub(super) directory: File,
    pub(super) name: OsString,
    /// The same file as a repository-relative path, for messages.
    pub(super) path: String,
    pub(super) own: OwnFile,
    /// The version this file displaced; `None` if the path was free.
    pub(super) displaced: Option<ReplacementBackup>,
}

/// How to recognize a file the settlement wrote, as long as nobody changed it.
#[derive(Clone)]
pub(super) struct OwnFile {
    identity: FileIdentity,
    /// The contents, in the `file:<sha256>` form that `unchanged` compares.
    digest: String,
    /// The owner's execute bit of a script; `None` for a document, which has none to keep.
    executable: Option<bool>,
}

impl OwnFile {
    /// `file` already has its final mode and is about to hold `bytes`, or holds them.
    pub(super) fn new(file: &File, path: &str, bytes: &[u8]) -> std::io::Result<Self> {
        let metadata = file.metadata()?;
        Ok(Self {
            identity: file_identity(file)?,
            digest: format!("file:{}", content_hash(bytes)),
            executable: is_script(path).then(|| script_is_executable(&metadata)),
        })
    }

    pub(super) fn matches(&self, file: &mut File) -> bool {
        file.metadata().is_ok_and(|metadata| {
            metadata.is_file()
                && self
                    .executable
                    .is_none_or(|executable| executable == script_is_executable(&metadata))
        }) && file_identity(file).is_ok_and(|current| current == self.identity)
            && unchanged(file, &self.digest)
    }
}

/// Why a file at the published path was not replaced.
pub(super) struct NotReplaced {
    pub(super) error: std::io::Error,
    /// The settlement's own file still is at its temporary name, so it may be deleted or tried
    /// again. Otherwise somebody else's file is there, or nothing.
    pub(super) staged: bool,
}

impl From<std::io::Error> for NotReplaced {
    fn from(error: std::io::Error) -> Self {
        Self {
            error,
            staged: true,
        }
    }
}

/// Names of versions that could not go back to the published path.
#[derive(Default)]
pub(super) struct TakenBack {
    /// The version from before the settlement.
    pub(super) earlier: Option<OsString>,
    /// A later save that was moved aside when yet another file took its path.
    pub(super) moved_save: Option<OsString>,
    /// Why the file at the path could not be examined; it was left there.
    pub(super) error: Option<std::io::Error>,
}

impl PublishedDoc {
    pub(super) fn commit(self, #[cfg(unix)] root: Option<&File>) -> Option<String> {
        let backup = self.displaced?;
        #[cfg(windows)]
        {
            delete_backup(&self.directory, backup);
            None
        }
        #[cfg(unix)]
        {
            // An open writer still names the displaced inode. Give it a short window to
            // finish; keep changed or unreadable files outside the roots carried into workers.
            let grace = std::time::Duration::from_millis(100);
            if let Some(wait) = grace.checked_sub(backup.displaced_at.elapsed()) {
                std::thread::sleep(wait);
            }
            if backup.unchanged(&self.directory) {
                unlink_at(&self.directory, &backup.name);
                return None;
            }
            let saved = root.and_then(|root| loop {
                let path = format!(
                    ".cortexkit/prefrontal/settle-saves/{}-{}",
                    copy_temp_name().to_string_lossy(),
                    self.name.to_string_lossy()
                );
                let (target, name) = parent(root, &path, true).ok()?;
                match rename_noreplace_between(&self.directory, &backup.name, &target, &name) {
                    Ok(()) => break Some(path),
                    Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
                    Err(_) => break None,
                }
            });
            // A nested filesystem or a directory I/O error can prevent the move; report the
            // name that still holds the save instead of unlinking it.
            Some(saved.unwrap_or_else(|| match self.path.rsplit_once('/') {
                Some((dir, _)) => format!("{dir}/{}", backup.name.to_string_lossy()),
                None => backup.name.to_string_lossy().into_owned(),
            }))
        }
    }

    /// Undo the publication unless somebody changed the file since. Returns a sentence that
    /// names every version left under another name.
    pub(super) fn take_back(self, id: &str) -> Option<String> {
        let path = self.path;
        let taken = take_back_at(&self.directory, &self.name, &self.own, self.displaced, id);
        let beside = |name: &OsStr| {
            let name = name.to_string_lossy();
            match path.rsplit_once('/') {
                Some((parent, _)) => format!("{parent}/{name}"),
                None => name.into_owned(),
            }
        };
        let mut facts = Vec::new();
        if let Some(error) = &taken.error {
            facts.push(format!(
                "the file at {path} couldn't be taken back and stays there: {error}"
            ));
        }
        if let Some(name) = &taken.earlier {
            facts.push(format!(
                "the version of {path} from before settle is now at {}; the file at {path} was left as it is",
                beside(name)
            ));
        }
        if let Some(name) = &taken.moved_save {
            facts.push(format!(
                "{path} was saved twice while settle was taking its file back: the newer save is at {path}, the older one at {}",
                beside(name)
            ));
        }
        (!facts.is_empty()).then(|| facts.join("; "))
    }
}

/// Names for a version that lost its path, in the order to try them.
pub(super) fn kept_names(name: &OsStr, id: &str) -> impl Iterator<Item = OsString> {
    let mut first = name.to_owned();
    first.push(format!(".before-settle-{id}"));
    (1usize..).map(move |counter| {
        let mut name = first.clone();
        if counter > 1 {
            name.push(format!("-{counter}"));
        }
        name
    })
}

/// Give a hidden file a name its owner can find. If that fails, it stays where it is.
#[cfg(unix)]
fn keep(directory: &File, hidden: OsString, name: &OsStr, id: &str) -> OsString {
    for kept in kept_names(name, id) {
        match rename_noreplace(directory, &hidden, &kept) {
            Ok(()) => return kept,
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(_) => break,
        }
    }
    hidden
}

/// Undo an exchange that displaced a file somebody had changed since launch. That file is at
/// `temporary` now. Whoever saves again before it is back hits the published file, so what
/// comes out of the path can be a newer save instead of the settlement's own file.
#[cfg(unix)]
pub(super) fn undo_exchange(
    directory: &File,
    temporary: &OsStr,
    name: &OsStr,
    own: &OwnFile,
    id: &str,
) -> NotReplaced {
    #[cfg(test)]
    test_hooks::run(&test_hooks::BEFORE_EXCHANGE_BACK);
    let changed = |facts: String| NotReplaced {
        error: std::io::Error::other(facts),
        staged: false,
    };
    // The exchange fails if the path became free, and the save may simply go there then.
    let recover = |error: std::io::Error| {
        if rename_noreplace(directory, temporary, name).is_ok() {
            return changed(format!(
                "someone saved {} and then removed it while settle was putting the worker's version there; their save is back at its path",
                name.to_string_lossy()
            ));
        }
        let kept = keep(directory, temporary.to_owned(), name, id);
        changed(format!(
            "someone saved {} while settle was putting the worker's version there, and their save couldn't be put back ({error}); it is at {}",
            name.to_string_lossy(),
            kept.to_string_lossy()
        ))
    };
    if let Err(error) = rename_exchange(directory, temporary, name) {
        return recover(error);
    }
    if inspect_child(directory, temporary).is_ok_and(|mut file| own.matches(&mut file)) {
        return std::io::Error::from(std::io::ErrorKind::AlreadyExists).into();
    }
    if let Err(error) = rename_exchange(directory, temporary, name) {
        return recover(error);
    }
    let older = keep(directory, temporary.to_owned(), name, id);
    changed(format!(
        "someone saved {} twice while settle was putting the worker's version there; the newer save is at its path, the older one at {}",
        name.to_string_lossy(),
        older.to_string_lossy()
    ))
}

/// Move whatever is at `name` to a free hidden name; `None` if nothing is there.
#[cfg(unix)]
fn move_aside(directory: &File, name: &OsStr) -> std::io::Result<Option<OsString>> {
    loop {
        let aside = copy_temp_name();
        match rename_noreplace(directory, name, &aside) {
            Ok(()) => return Ok(Some(aside)),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        }
    }
}

// A file at a name anybody can write to can't be compared and deleted in one step, so it is
// moved to a private name first. Every later rename refuses to replace a file that appeared
// at the target meanwhile.
#[cfg(unix)]
fn take_back_at(
    directory: &File,
    name: &OsStr,
    own: &OwnFile,
    displaced: Option<ReplacementBackup>,
    id: &str,
) -> TakenBack {
    let displaced = displaced.map(|backup| backup.name);
    let aside = match move_aside(directory, name) {
        Ok(aside) => aside,
        Err(error) => {
            return TakenBack {
                earlier: displaced.map(|earlier| keep(directory, earlier, name, id)),
                error: Some(error),
                ..Default::default()
            }
        }
    };
    #[cfg(test)]
    test_hooks::run(&test_hooks::AFTER_MOVE_ASIDE);
    let save = aside.as_ref().filter(|aside| {
        !inspect_child(directory, aside).is_ok_and(|mut file| own.matches(&mut file))
    });
    if let Some(save) = save {
        let returned = rename_noreplace(directory, save, name).is_ok();
        return TakenBack {
            earlier: displaced.map(|earlier| keep(directory, earlier, name, id)),
            moved_save: (!returned).then(|| keep(directory, save.clone(), name, id)),
            error: None,
        };
    }
    let earlier = displaced.and_then(|earlier| {
        rename_noreplace(directory, &earlier, name)
            .is_err()
            .then(|| keep(directory, earlier, name, id))
    });
    if let Some(published) = aside {
        unlink_at(directory, &published);
    }
    TakenBack {
        earlier,
        ..Default::default()
    }
}

/// Points between two renames where a test can save a file as somebody else would.
#[cfg(all(unix, test))]
pub(crate) mod test_hooks {
    use std::cell::RefCell;

    type Hook = RefCell<Option<Box<dyn FnOnce()>>>;

    thread_local! {
        pub(crate) static BEFORE_EXCHANGE: Hook = const { RefCell::new(None) };
        pub(super) static BEFORE_EXCHANGE_BACK: Hook = const { RefCell::new(None) };
        pub(super) static AFTER_MOVE_ASIDE: Hook = const { RefCell::new(None) };
        /// Refuse every replacement, as Windows does while a program holds the file open.
        pub(crate) static HELD_OPEN: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    }

    pub(crate) fn set(point: &'static std::thread::LocalKey<Hook>, hook: impl FnOnce() + 'static) {
        point.with_borrow_mut(|slot| *slot = Some(Box::new(hook)));
    }

    /// Runs the hook once.
    pub(in crate::internal_docs) fn run(point: &'static std::thread::LocalKey<Hook>) {
        if let Some(hook) = point.take() {
            hook();
        }
    }
}

#[cfg(test)]
#[path = "rollback_tests.rs"]
mod tests;

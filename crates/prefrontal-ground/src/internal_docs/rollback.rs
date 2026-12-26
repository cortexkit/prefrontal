//! Take documents back out of the primary checkout when the settlement that published them
//! fails. Nobody else holds these files still: an editor may save at the same path meanwhile,
//! and Git keeps no copy of them. So only the published file itself is ever deleted, and every
//! other version stays on disk under some name.

#[cfg(windows)]
use super::windows::take_back_at;
#[cfg(unix)]
use super::{copy_temp_name, inspect_child, rename_noreplace, unlink_at};
use super::{delete_backup, file_identity, unchanged, ReplacementBackup};
use crate::worktree::platform::FileIdentity;
use std::ffi::{OsStr, OsString};
use std::fs::File;

/// One file a settlement put at `name` in `directory`.
pub(super) struct PublishedDoc {
    pub(super) directory: File,
    pub(super) name: OsString,
    /// The same file as a repository-relative path, for messages.
    pub(super) path: String,
    pub(super) identity: FileIdentity,
    /// The published contents, in the `file:<sha256>` form that `unchanged` compares.
    pub(super) digest: String,
    /// The version this file displaced; `None` if the path was free.
    pub(super) displaced: Option<ReplacementBackup>,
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
    pub(super) fn commit(self) {
        if let Some(backup) = self.displaced {
            delete_backup(&self.directory, backup);
        }
    }

    /// Undo the publication unless somebody changed the file since. Returns a sentence that
    /// names every version left under another name.
    pub(super) fn take_back(self, id: &str) -> Option<String> {
        let path = self.path;
        let taken = take_back_at(
            &self.directory,
            &self.name,
            self.identity,
            &self.digest,
            self.displaced,
            id,
        );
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

/// Whether the open file still is the published one, with the published contents.
pub(super) fn is_published(file: &mut File, identity: FileIdentity, digest: &str) -> bool {
    file.metadata().is_ok_and(|metadata| metadata.is_file())
        && file_identity(file).is_ok_and(|current| current == identity)
        && unchanged(file, digest)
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
    identity: FileIdentity,
    digest: &str,
    displaced: Option<ReplacementBackup>,
    id: &str,
) -> TakenBack {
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
    if let Some(hook) = AFTER_MOVE_ASIDE.with(|hook| hook.borrow_mut().take()) {
        hook();
    }
    let save = aside.as_ref().filter(|aside| {
        !inspect_child(directory, aside)
            .is_ok_and(|mut file| is_published(&mut file, identity, digest))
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

#[cfg(all(unix, test))]
thread_local! {
    /// Runs once, after the file at a published path was moved aside.
    pub(super) static AFTER_MOVE_ASIDE: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
#[path = "rollback_tests.rs"]
mod tests;

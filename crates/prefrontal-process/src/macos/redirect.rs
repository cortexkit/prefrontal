//! A bare name with a changed PATH makes std fork, and std cannot change a
//! builder's program after construction. Give std an absolute sentinel and
//! replace just the executable path in its posix_spawnp call. The actual
//! program is resolved at each spawn, and argv[0] keeps the original name.

use std::{
    borrow::Cow,
    cell::RefCell,
    ffi::{CStr, CString, OsStr, OsString},
    io,
    os::unix::{ffi::OsStrExt, process::CommandExt},
    process::Command,
    sync::atomic::{AtomicUsize, Ordering},
};

use super::{cstring, resolve_program};

pub(crate) fn command(program: &OsStr) -> (Command, Option<OsString>) {
    if program.as_bytes().contains(&b'/') {
        return (Command::new(program), None);
    }
    static NEXT_SENTINEL: AtomicUsize = AtomicUsize::new(0);
    let id = NEXT_SENTINEL.fetch_add(1, Ordering::Relaxed);
    // /dev/null is not a directory, so an unsubstituted path cannot run.
    let mut command = Command::new(format!("/dev/null/prefrontal-process-{id}"));
    command.arg0(program);
    (command, Some(program.to_owned()))
}

pub(super) struct Redirect {
    sentinel: CString,
    pub(super) path: CString,
}

impl Redirect {
    pub(super) fn resolve(command: &Command, program: &OsStr, clear_env: bool) -> io::Result<Self> {
        if program.as_bytes().contains(&0) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "process program contains NUL",
            ));
        }
        let search = match command.get_envs().find(|(key, _)| *key == "PATH") {
            Some((_, value)) => value.map(Cow::Borrowed),
            None if !clear_env => std::env::var_os("PATH").map(Cow::Owned),
            None => None,
        };
        let cwd = command.get_current_dir();
        let path = resolve_program(program, search.as_deref(), cwd)?;
        let absolute = if path.is_relative() {
            // A relative PATH entry is relative to the child's cwd, not the
            // parent's. Keep std's own chdir action for the child itself.
            let path = match cwd {
                Some(cwd) => cwd.join(path),
                None => path,
            };
            std::path::absolute(path)?
        } else {
            path
        };
        Ok(Self {
            sentinel: cstring(command.get_program())?,
            path: cstring(absolute.as_os_str())?,
        })
    }

    pub(super) fn install(self, token: usize) -> io::Result<()> {
        PENDING_PATH
            .try_with(|slot| {
                *slot.borrow_mut() = Some((token, self));
            })
            .map_err(io::Error::other)
    }
}

thread_local! {
    // std and Tokio both call posix_spawnp synchronously on the armed thread.
    // The atfork handler only checks whether a disclaimed spawn is in
    // progress; it reads that marker from pthread thread-specific storage.
    static PENDING_PATH: RefCell<Option<(usize, Redirect)>> = const { RefCell::new(None) };
}

/// Take the path only for the matching builder on this specific spawn arm.
/// An unrelated call leaves the path waiting for std's call.
pub(super) fn take(token: usize, file: &CStr) -> Option<Redirect> {
    PENDING_PATH
        .try_with(|slot| {
            let mut slot = slot.try_borrow_mut().ok()?;
            let (owner, redirect) = slot.as_ref()?;
            if *owner == token && redirect.sentinel.as_c_str() == file {
                return slot.take().map(|(_, redirect)| redirect);
            }
            None
        })
        .ok()
        .flatten()
}

pub(super) fn pending(token: usize) -> bool {
    PENDING_PATH
        .try_with(|slot| {
            slot.borrow()
                .as_ref()
                .is_some_and(|(owner, _)| *owner == token)
        })
        .unwrap_or(false)
}

pub(super) fn clear(token: usize) {
    let _ = PENDING_PATH.try_with(|slot| {
        let mut slot = slot.borrow_mut();
        if slot.as_ref().is_some_and(|(owner, _)| *owner == token) {
            *slot = None;
        }
    });
}

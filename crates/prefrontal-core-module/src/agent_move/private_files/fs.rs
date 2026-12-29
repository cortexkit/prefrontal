//! Open each component from a checked directory; never open a link as a file or directory.
use std::ffi::OsStr;
use std::fs::{File, Metadata};
use std::io;
use std::path::Path;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Kind {
    File,
    Directory,
    Other,
}

pub(super) struct Entry {
    pub name: std::ffi::OsString,
    pub kind: Kind,
    pub size: u64,
}

#[cfg(unix)]
#[path = "fs/unix.rs"]
mod platform;
#[cfg(windows)]
#[path = "fs/windows.rs"]
mod platform;

pub(super) use platform::{executable, same_file, set_executable, Directory};

pub(super) fn not_found<T>(value: io::Result<T>) -> io::Result<Option<T>> {
    match value {
        Ok(value) => Ok(Some(value)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

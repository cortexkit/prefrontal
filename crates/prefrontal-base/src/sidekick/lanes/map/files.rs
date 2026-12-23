use super::InvalidKind;
use std::{
    collections::HashMap,
    ffi::OsString,
    io::{self, ErrorKind},
    path::{Component, Path, PathBuf},
};

type Failure = (InvalidKind, String);

#[cfg(test)]
thread_local! {
    pub(super) static CONTENT_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

pub(super) fn read_bytes(path: &Path) -> io::Result<Vec<u8>> {
    #[cfg(test)]
    CONTENT_READS.set(CONTENT_READS.get() + 1);
    std::fs::read(path)
}

/// A submit shares authorization and file contents across validation and rendering.
#[derive(Default)]
pub(super) struct CitedFiles {
    // Keep exact spellings: a trailing slash can change whether a path resolves.
    resolved: HashMap<OsString, Result<PathBuf, Failure>>,
    contents: HashMap<PathBuf, Result<IndexedFile, String>>,
}

impl CitedFiles {
    pub(super) fn validate(
        &mut self,
        root: &Path,
        canonical_root: &Path,
        joined: PathBuf,
    ) -> Result<(&Path, &IndexedFile), Failure> {
        let canonical = self
            .resolved
            .entry(joined.into_os_string())
            .or_insert_with_key(|path| authorize(Path::new(path), root, canonical_root))
            .as_ref()
            .map_err(Clone::clone)?;
        let file = self
            .contents
            .entry(canonical.clone())
            .or_insert_with_key(|path| {
                let bytes = read_bytes(path)
                    .map_err(|error| format!("the file could not be read: {error}"))?;
                if bytes.contains(&0) {
                    return Err("binary: file contains a NUL byte".into());
                }
                std::str::from_utf8(&bytes).map_err(|_| "binary: file is not valid UTF-8")?;
                Ok(IndexedFile::new(bytes))
            })
            .as_ref()
            .map_err(|reason| (InvalidKind::Refused, reason.clone()))?;
        Ok((canonical, file))
    }

    pub(super) fn get(&self, canonical: &Path) -> Option<&IndexedFile> {
        self.contents.get(canonical)?.as_ref().ok()
    }
}

fn authorize(joined: &Path, root: &Path, canonical_root: &Path) -> Result<PathBuf, Failure> {
    use InvalidKind::{Missing, Refused};
    let outside = || {
        (
            Refused,
            "outside root: path is outside the binding root".into(),
        )
    };
    let canonical = match joined.canonicalize() {
        Ok(path) if path.starts_with(canonical_root) => path,
        Ok(_) => return Err(outside()),
        Err(error) => {
            if error.kind() == ErrorKind::NotFound {
                let within = joined
                    .strip_prefix(root)
                    .or_else(|_| joined.strip_prefix(canonical_root))
                    .is_ok_and(|p| !p.components().any(|part| part == Component::ParentDir));
                if !within {
                    return Err(outside());
                }
                if missing_inside_root(joined, canonical_root) {
                    return Err((Missing, "missing: file does not exist".into()));
                }
            }
            return Err((
                Refused,
                format!("the path could not be resolved inside your root: {error}"),
            ));
        }
    };
    let metadata = canonical
        .symlink_metadata()
        .map_err(|error| (Refused, format!("the file could not be checked: {error}")))?;
    if !metadata.is_file() {
        return Err((Refused, "the path is not a regular file".into()));
    }
    Ok(canonical)
}

fn missing_inside_root(path: &Path, root: &Path) -> bool {
    // A nonexistent target cannot be canonicalized. Check its closest
    // existing ancestor so a dangling link or an escape is not a missing file.
    for ancestor in path.ancestors() {
        match ancestor.symlink_metadata() {
            Err(error) if error.kind() == ErrorKind::NotFound => continue,
            Ok(_) if ancestor != path => {
                return ancestor.canonicalize().is_ok_and(|p| p.starts_with(root));
            }
            _ => return false,
        }
    }
    false
}

pub(super) struct IndexedFile {
    bytes: Vec<u8>,
    ends: Vec<usize>,
}

impl IndexedFile {
    pub(super) fn new(bytes: Vec<u8>) -> Self {
        let mut ends: Vec<_> = bytes
            .iter()
            .enumerate()
            .filter_map(|(i, byte)| (*byte == b'\n').then_some(i + 1))
            .collect();
        if ends.last().copied().unwrap_or(0) < bytes.len() {
            ends.push(bytes.len());
        }
        Self { bytes, ends }
    }

    pub(super) fn line_count(&self) -> usize {
        self.ends.len()
    }

    pub(super) fn append_line(&self, index: usize, out: &mut String) {
        let start = index.checked_sub(1).map_or(0, |prev| self.ends[prev]);
        let line = &self.bytes[start..self.ends[index]];
        if line.ends_with(b"\n") {
            out.push_str(&String::from_utf8_lossy(line));
        } else {
            // The final unterminated line gets a newline, without a lone trailing CR.
            out.push_str(&String::from_utf8_lossy(
                line.strip_suffix(b"\r").unwrap_or(line),
            ));
            out.push('\n');
        }
    }
}

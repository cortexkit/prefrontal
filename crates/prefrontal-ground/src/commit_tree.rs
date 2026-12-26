//! Looks up and reads many files of one commit with a few Git processes.

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsStr;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use prefrontal_process::Command;
use sha2::{Digest, Sha256};

use crate::bounded_process::run_streamed;

/// Windows limits a command line to 32,767 characters.
const LOOKUP_BYTES: usize = 16 * 1024;
const LOOKUP_PATHS: usize = 500;
/// Stops a Git that hangs, for example in a filter. Normal reads take milliseconds.
const READ_TIMEOUT: Duration = Duration::from_secs(600);

/// What a commit has at a path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitEntry {
    mode: String,
    object: String,
    /// The path as Git spells it. The spelling that was asked for can differ, for example in
    /// how it composes an accented character.
    path: String,
}

impl CommitEntry {
    /// A regular file, so neither a symlink nor a submodule.
    pub fn is_file(&self) -> bool {
        matches!(self.mode.as_str(), "100644" | "100755")
    }

    pub fn is_folder(&self) -> bool {
        self.mode == "040000"
    }
}

/// Git prints such a path exactly as it was asked, so one answer can hold many of them. It
/// changes others, for example by composing characters or dropping `./`.
fn is_plain(path: &str) -> bool {
    path.bytes()
        .all(|byte| byte == b' ' || byte.is_ascii_graphic() && byte != b'\\')
        && !path.starts_with(' ')
        && is_direct(path)
}

fn is_direct(path: &str) -> bool {
    path.split('/').all(|part| !matches!(part, "" | "." | ".."))
}

/// Whether one `git cat-file --batch` can read this file along with others. Each request is a
/// line with the object, white space and Git's own spelling of the path, which selects the
/// filters.
///
/// A path like `a/../b` can be looked up, but Git refuses to read it. That has to stay so,
/// because evidence is stored under the path that was asked for.
fn fits_a_batch(asked: &str, entry: &CommitEntry) -> bool {
    is_direct(asked)
        && !(cfg!(windows) && asked.contains('\\'))
        && !entry.path.starts_with(' ')
        && !entry.path.contains(char::is_control)
}

fn git(repo_root: &Path, operation: &str) -> Result<Command, String> {
    #[cfg(test)]
    tests::GIT_RUNS.with(|runs| runs.set(runs.get() + 1));
    let mut command =
        crate::git_policy::operation_command(repo_root, OsStr::new("git"), OsStr::new(operation))?;
    command.arg(operation);
    Ok(command)
}

/// Lists what `commit` has at `paths`. With `parents`, the folders above them are listed too.
fn list(
    repo_root: &Path,
    commit: &str,
    paths: &[&str],
    parents: bool,
) -> Result<Vec<CommitEntry>, String> {
    let mut command = git(repo_root, "ls-tree")?;
    command.arg("-z");
    if parents {
        command.arg("-t");
    }
    command.args([commit, "--"]).args(paths);
    let output = crate::worktree::run_core_git_command(command)?;
    if !output.status.success() {
        return Err(format!(
            "git ls-tree {commit}: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    Ok(String::from_utf8_lossy(&output.stdout)
        .split('\0')
        .filter_map(|entry| {
            let (details, path) = entry.split_once('\t')?;
            let mut details = details.split(' ');
            Some(CommitEntry {
                mode: details.next()?.to_string(),
                object: details.nth(1)?.to_string(),
                path: path.to_string(),
            })
        })
        .collect())
}

/// What `commit` has at each of `paths`: `None` for a path it doesn't have, or why Git couldn't
/// tell.
pub fn find_entries<'a>(
    repo_root: &Path,
    commit: &str,
    paths: impl IntoIterator<Item = &'a str>,
) -> BTreeMap<String, Result<Option<CommitEntry>, String>> {
    let (plain, other): (Vec<_>, Vec<_>) = paths
        .into_iter()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .partition(|path| is_plain(path));
    let mut found = BTreeMap::new();
    let mut rest = plain.as_slice();
    while !rest.is_empty() {
        let mut bytes = 0;
        let count = rest
            .iter()
            .take(LOOKUP_PATHS)
            .take_while(|path| {
                bytes += path.len() + 3;
                bytes <= LOOKUP_BYTES
            })
            .count()
            .max(1);
        let (batch, later) = rest.split_at(count);
        rest = later;
        // A folder that is asked for together with a file in it is only listed as a parent.
        let listed = list(repo_root, commit, batch, true).map(|entries| {
            entries
                .into_iter()
                .map(|entry| (entry.path.clone(), entry))
                .collect::<BTreeMap<_, _>>()
        });
        for path in batch {
            let entry = match &listed {
                Ok(entries) => Ok(entries.get(*path).cloned()),
                Err(error) => Err(error.clone()),
            };
            found.insert(path.to_string(), entry);
        }
    }
    for path in other {
        let entry = list(repo_root, commit, &[path], false).map(|entries| {
            let mut entry = entries.into_iter().next()?;
            if path.ends_with('/') {
                // Git lists what is in the folder instead of the folder.
                entry.mode = "040000".into();
            }
            Some(entry)
        });
        found.insert(path.to_string(), entry);
    }
    found
}

/// A part of one file, in the order of its bytes.
#[derive(Debug, PartialEq, Eq)]
pub enum FilePiece<'a> {
    Bytes(&'a [u8]),
    /// The file is complete.
    End,
    /// Git couldn't read the file. Pieces that came before don't count.
    Unreadable,
}

/// Hands over the bytes that a checkout of `commit` would place at each path, with the
/// checkout's filters applied. `read` gets a file's index and its next piece; the pieces of two
/// files never mix.
pub fn read_files(
    repo_root: &Path,
    commit: &str,
    files: &[(String, CommitEntry)],
    mut read: impl FnMut(usize, FilePiece<'_>),
) {
    let (together, alone): (Vec<usize>, Vec<usize>) = (0..files.len()).partition(|index| {
        let (path, entry) = &files[*index];
        fits_a_batch(path, entry)
    });
    let mut rest = together.as_slice();
    while !rest.is_empty() {
        let mut reader = BatchReader::new(rest);
        let mut input = String::new();
        for index in rest {
            let entry = &files[*index].1;
            input.push_str(&format!(
                "{} {}\n{}\n",
                entry.object, entry.path, reader.end_name
            ));
        }
        let run = git(repo_root, "cat-file").and_then(|mut command| {
            command.args(["--batch", "--filters"]);
            run_streamed(
                command,
                Some(input.as_bytes()),
                Some(Instant::now() + READ_TIMEOUT),
                4096,
                |bytes| reader.push(bytes, &mut read),
            )
        });
        rest = &rest[reader.finished..];
        let Some((failed, later)) = rest.split_first() else {
            break;
        };
        read(*failed, FilePiece::Unreadable);
        rest = later;
        // A filter that fails ends Git, which can still read the files after this one.
        if run.is_ok_and(|run| matches!(run.end, crate::bounded_process::StreamEnd::TimedOut))
            || crate::call_keepalive::blocking::check().is_err()
        {
            for index in rest {
                read(*index, FilePiece::Unreadable);
            }
            break;
        }
    }
    for index in alone {
        #[cfg(test)]
        tests::GIT_RUNS.with(|runs| runs.set(runs.get() + 2));
        let bytes = crate::worktree::repository_tree_file_bytes(
            &repo_root.to_string_lossy(),
            commit,
            &files[index].0,
        );
        match bytes {
            Ok(Some(bytes)) => {
                read(index, FilePiece::Bytes(&bytes));
                read(index, FilePiece::End);
            }
            Ok(None) | Err(_) => read(index, FilePiece::Unreadable),
        }
    }
}

/// Splits the output of `git cat-file --batch --filters` into files.
///
/// Git prints each file's size before the filters run, so the size doesn't tell where a file
/// ends. Between two files, Git is therefore asked for an object that doesn't exist. Its answer
/// names that object, and nobody can put that name into a file beforehand.
struct BatchReader<'a> {
    files: &'a [usize],
    finished: usize,
    end_name: String,
    /// What Git prints after the last byte of a file.
    end: Vec<u8>,
    pending: Vec<u8>,
    in_file: bool,
}

impl<'a> BatchReader<'a> {
    fn new(files: &'a [usize]) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default();
        let seed = format!(
            "{} {} {}",
            std::process::id(),
            now.as_nanos(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        let end_name = format!("prefrontal.end.{:x}", Sha256::digest(seed));
        Self {
            files,
            finished: 0,
            end: format!("\n{end_name} missing\n").into_bytes(),
            end_name,
            pending: Vec::new(),
            in_file: false,
        }
    }

    /// Returns false when Git's answer can't be understood.
    fn push(&mut self, bytes: &[u8], read: &mut impl FnMut(usize, FilePiece<'_>)) -> bool {
        self.pending.extend_from_slice(bytes);
        let mut used = 0;
        while let Some(file) = self.files.get(self.finished) {
            let rest = &self.pending[used..];
            if self.in_file {
                let Some(length) = find(rest, &self.end) else {
                    // The rest may be the beginning of the end.
                    let certain = rest.len().saturating_sub(self.end.len() - 1);
                    if certain > 0 {
                        read(*file, FilePiece::Bytes(&rest[..certain]));
                        used += certain;
                    }
                    break;
                };
                if length > 0 {
                    read(*file, FilePiece::Bytes(&rest[..length]));
                }
                read(*file, FilePiece::End);
                used += length + self.end.len();
                self.in_file = false;
                self.finished += 1;
                continue;
            }
            let Some(length) = rest.iter().position(|byte| *byte == b'\n') else {
                break;
            };
            let header = &rest[..length];
            if header.ends_with(b" missing") {
                let end = &self.end[1..];
                let after = &rest[length + 1..];
                if after.len() < end.len() {
                    break;
                }
                if !after.starts_with(end) {
                    return false;
                }
                read(*file, FilePiece::Unreadable);
                used += length + 1 + end.len();
                self.finished += 1;
            } else if header.split(|byte| *byte == b' ').nth(1) == Some(b"blob") {
                used += length + 1;
                self.in_file = true;
            } else {
                return false;
            }
        }
        self.pending.drain(..used);
        true
    }
}

fn find(bytes: &[u8], end: &[u8]) -> Option<usize> {
    (0..bytes.len()).find(|index| bytes[*index] == end[0] && bytes[*index..].starts_with(end))
}

#[cfg(test)]
mod tests;

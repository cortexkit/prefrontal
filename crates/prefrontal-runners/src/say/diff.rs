use std::path::Path;

use cortexkit_role_tool_display::message::{MessageDiffFile, MessageRepo};
use prefrontal_process::Command;
#[cfg(any(test, feature = "test-support"))]
use serde::Serialize;

use super::error::SayError;
use crate::artifacts_v2::{CopyFailure, PrivateCopy, PrivateCopyWriter};
use crate::bounded_process::{run_streamed, StreamEnd};

const MAX_DISPLAY_FILES: usize = 200;

#[cfg_attr(
    any(test, feature = "test-support"),
    derive(Serialize),
    serde(rename_all = "snake_case")
)]
pub enum DiffRevision {
    Commit(String),
    Range { base: String, head: String },
}

#[derive(Default)]
#[cfg_attr(any(test, feature = "test-support"), derive(Serialize))]
pub struct Counts {
    pub added: u64,
    pub removed: u64,
}

pub struct Diff {
    pub patch: PrivateCopy,
    pub repo: MessageRepo,
    pub revision: DiffRevision,
    pub files: Vec<MessageDiffFile>,
    pub totals: Counts,
}

/// The change in the checkout at `root`, which the caller named `source`. Git is stopped as soon as
/// the patch is larger than `max_bytes`.
pub fn prepare(
    root: &Path,
    source: &str,
    commit: Option<&str>,
    range: Option<&str>,
    max_bytes: u64,
) -> Result<Diff, SayError> {
    let revision = match (commit, range) {
        (Some(commit), None) => {
            DiffRevision::Commit(resolve_commit(root, commit)?.ok_or_else(|| {
                SayError::UnknownCommit {
                    commit: commit.into(),
                }
            })?)
        }
        (None, Some(range)) => {
            let unknown = || SayError::UnknownRange {
                range: range.into(),
            };
            let (base, head, three_dot) = if let Some((base, head)) = range.split_once("...") {
                (base, head, true)
            } else if let Some((base, head)) = range.split_once("..") {
                (base, head, false)
            } else {
                return Err(unknown());
            };
            let mut base = resolve_commit(root, base)?.ok_or_else(unknown)?;
            let head = resolve_commit(root, head)?.ok_or_else(unknown)?;
            if three_dot {
                base = object_id(&git(root, &["merge-base", &base, &head])?.ok_or_else(unknown)?)
                    .ok_or(SayError::DiffFailed)?;
            }
            DiffRevision::Range { base, head }
        }
        _ => return Err(SayError::InvalidArguments),
    };
    let arguments = |format| {
        let mut command = match &revision {
            DiffRevision::Commit(_) => {
                vec!["show", "--format=", "--diff-merges=first-parent", "--root"]
            }
            DiffRevision::Range { .. } => vec!["diff"],
        };
        command.extend([
            "--no-ext-diff",
            "--no-textconv",
            "--no-color",
            "--find-renames",
            "--src-prefix=a/",
            "--dst-prefix=b/",
            format,
        ]);
        if format == "--patch" {
            command.extend(["--full-index", "--binary"]);
        } else {
            command.push("-z");
        }
        match &revision {
            DiffRevision::Commit(sha) => command.push(sha),
            DiffRevision::Range { base, head } => command.extend([base.as_str(), head.as_str()]),
        }
        command.push("--");
        command
    };
    let patch =
        copy_output(root, &arguments("--patch"), max_bytes).map_err(|failure| match failure {
            CopyFailure::Source(_) => SayError::DiffFailed,
            CopyFailure::TooLarge { .. } => SayError::DiffTooLarge {
                repo: source.into(),
                limit: max_bytes,
            },
            CopyFailure::Store(_) => SayError::MediaStoreFailed,
        })?;
    let numstat = git(root, &arguments("--numstat"))?.ok_or(SayError::DiffFailed)?;
    let (files, totals) = parse_numstat(&numstat)?;
    let repo = match crate::repository::for_root(root) {
        Some(repo) => {
            let mut identity = MessageRepo::new(repo.name);
            identity.host = Some(repo.host);
            identity.owner = Some(repo.owner);
            identity
        }
        None => MessageRepo::new(
            root.file_name()
                .and_then(|name| name.to_str())
                .ok_or(SayError::DiffFailed)?,
        ),
    };
    Ok(Diff {
        patch,
        repo,
        revision,
        files,
        totals,
    })
}

fn resolve_commit(root: &Path, revision: &str) -> Result<Option<String>, SayError> {
    if revision.is_empty() {
        return Ok(None);
    }
    let output = git(
        root,
        &[
            "rev-parse",
            "--verify",
            "--end-of-options",
            &format!("{revision}^{{commit}}"),
        ],
    )?;
    output
        .map(|bytes| object_id(&bytes).ok_or(SayError::DiffFailed))
        .transpose()
}

fn object_id(bytes: &[u8]) -> Option<String> {
    let id = std::str::from_utf8(bytes).ok()?.trim_end();
    if matches!(id.len(), 40 | 64) && id.bytes().all(|b| b.is_ascii_hexdigit()) {
        Some(id.to_owned())
    } else {
        None
    }
}

fn git(root: &Path, args: &[&str]) -> Result<Option<Vec<u8>>, SayError> {
    let output = crate::call_keepalive::blocking::output(git_command(root, args))
        .map_err(|_| SayError::DiffFailed)?;
    Ok(output.status.success().then_some(output.stdout))
}

/// What git prints, in a private copy. A failed run counts as an unreadable source.
fn copy_output(root: &Path, args: &[&str], max_bytes: u64) -> Result<PrivateCopy, CopyFailure> {
    let mut copy = PrivateCopyWriter::create(max_bytes)?;
    let mut failure = None;
    let run = run_streamed(git_command(root, args), None, None, 0, |bytes| {
        failure = copy.append(bytes).err();
        failure.is_none()
    })
    .map_err(std::io::Error::other)?;
    if let Some(failure) = failure {
        return Err(failure);
    }
    match run.end {
        StreamEnd::Exited(status) if status.success() => Ok(copy.finish()),
        _ => Err(std::io::Error::other("git made no diff").into()),
    }
}

fn git_command(root: &Path, args: &[&str]) -> Command {
    // Read only what the checkout already holds: never run a diff program the
    // repository configures, and never fetch missing objects from a remote.
    let mut command = Command::git();
    command
        .current_dir(root)
        .env_remove("GIT_DIR")
        .env_remove("GIT_COMMON_DIR")
        .env_remove("GIT_WORK_TREE")
        .env("GIT_NO_LAZY_FETCH", "1")
        .args(args);
    command
}

fn parse_numstat(bytes: &[u8]) -> Result<(Vec<MessageDiffFile>, Counts), SayError> {
    let mut files = Vec::new();
    let mut totals = Counts::default();
    let mut fields = bytes.split(|&b| b == 0);
    while let Some(line) = fields.next().filter(|line| !line.is_empty()) {
        let mut line = line.splitn(3, |&b| b == b'\t');
        let added = line.next().ok_or(SayError::DiffFailed)?;
        let removed = line.next().ok_or(SayError::DiffFailed)?;
        let mut path = line.next().ok_or(SayError::DiffFailed)?;
        let from = if path.is_empty() {
            let from = fields.next().ok_or(SayError::DiffFailed)?;
            path = fields
                .next()
                .filter(|path| !path.is_empty())
                .ok_or(SayError::DiffFailed)?;
            Some(String::from_utf8_lossy(from).into_owned())
        } else {
            None
        };
        let path = String::from_utf8_lossy(path).into_owned();
        let file = if added == b"-" && removed == b"-" {
            MessageDiffFile::Binary {
                path,
                from,
                binary: true,
            }
        } else {
            let count = |s| {
                std::str::from_utf8(s)
                    .map_err(|_| SayError::DiffFailed)?
                    .parse::<u64>()
                    .map_err(|_| SayError::DiffFailed)
            };
            let added = count(added)?;
            let removed = count(removed)?;
            totals.added = totals
                .added
                .checked_add(added)
                .ok_or(SayError::DiffFailed)?;
            totals.removed = totals
                .removed
                .checked_add(removed)
                .ok_or(SayError::DiffFailed)?;
            MessageDiffFile::Text {
                path,
                from,
                added,
                removed,
            }
        };
        // The card previews up to 200 files; the totals and patch cover every file.
        if files.len() < MAX_DISPLAY_FILES {
            files.push(file);
        }
    }
    Ok((files, totals))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, to_value};

    #[test]
    fn numstat_preserves_renames_binary_files_and_tabs_in_paths() {
        let (files, totals) =
            parse_numstat(b"3\t5\tnew\tname\0-\t-\timage.dat\0\x30\t2\t\0old\0new\0").unwrap();
        assert_eq!(
            to_value(files).unwrap(),
            json!([
                {"path":"new\tname","added":3,"removed":5},
                {"path":"image.dat","binary":true},
                {"path":"new","from":"old","added":0,"removed":2},
            ])
        );
        assert_eq!(to_value(totals).unwrap(), json!({"added":3,"removed":7}));
    }
}

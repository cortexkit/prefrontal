//! Merge two commits into a tree without a checkout, and read which paths conflict.
//!
//! `git merge-tree --write-tree` does this since Git 2.38. For an older Git the
//! same merge is put together in a temporary index, from commands every Git has.

use super::{git_commands, git_failure, is_full_sha, Refusal};
use std::collections::BTreeMap;
use std::io;
use std::path::Path;
use std::process::Output;

/// The code of a refusal for a merge that Git itself could not make.
pub(super) const MERGE_FAILED: &str = "virtual_merge_failed";

/// Git calls a file binary when a NUL is among this many first bytes.
const BINARY_PROBE: usize = 8000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeliveryConflict {
    /// Both sides changed the same lines of a text file.
    Contents,
    Other,
}

#[derive(Debug, PartialEq, Eq)]
pub struct VirtualMerge {
    pub clean: bool,
    /// `None` when Git's answer names no tree.
    ///
    /// With conflicts, the tree is only good for comparing the paths that are not
    /// in conflict: at the others it holds text with conflict markers, one side's
    /// version, or nothing.
    pub tree: Option<String>,
    /// `None` when Git reports a conflict in words that can't be read.
    pub conflicts: Option<BTreeMap<String, DeliveryConflict>>,
}

impl VirtualMerge {
    pub(super) fn clean_tree(self) -> Option<String> {
        self.tree.filter(|_| self.clean)
    }
}

/// One Git command of a merge. The caller runs it under its own Git policy,
/// deadline and object store.
#[derive(Default)]
pub(super) struct GitStep<'a> {
    pub(super) args: &'a [&'a str],
    /// The index to use instead of the checkout's.
    pub(super) index: Option<&'a Path>,
    pub(super) input: Option<&'a [u8]>,
}

/// Keeps Git from putting a part of a temporary index into the repository.
pub(super) const WHOLE_INDEX: [&str; 2] = ["-c", "core.splitIndex=false"];

pub(super) type RunGit<'a> = &'a mut dyn FnMut(&GitStep<'_>) -> Result<Output, Refusal>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum MergeWay {
    /// `merge-tree`, which is told the merge base.
    MergeTree,
    /// `merge-tree` before Git 2.40, which only takes the base from the history.
    MergeTreeFindsBase,
    /// No `merge-tree --write-tree`.
    Index,
}

impl MergeWay {
    fn of_this_git() -> Self {
        // The index way finds no renames: a delivered file that the branch moved
        // is in conflict there, and the settlement has to name it.
        if !prefrontal_process::git_at_least(2, 38) {
            Self::Index
        } else if !prefrontal_process::git_at_least(2, 40) {
            Self::MergeTreeFindsBase
        } else {
            Self::MergeTree
        }
    }
}

/// Merge `sides`, ours first, from `base` or else from the merge base in their history.
pub(super) fn virtual_merge(
    run: RunGit<'_>,
    base: Option<&str>,
    sides: [&str; 2],
) -> Result<VirtualMerge, Refusal> {
    virtual_merge_by(MergeWay::of_this_git(), run, base, sides)
}

pub(super) fn virtual_merge_by(
    way: MergeWay,
    run: RunGit<'_>,
    base: Option<&str>,
    [ours, theirs]: [&str; 2],
) -> Result<VirtualMerge, Refusal> {
    if way == MergeWay::Index {
        return merge_in_index(run, base, [ours, theirs]);
    }
    let mut args = vec![
        "merge-tree",
        "--write-tree",
        "--name-only",
        "--messages",
        "-z",
    ];
    let own_parents;
    match base {
        Some(base) if way == MergeWay::MergeTreeFindsBase => {
            // Both sides get a history of their own, in which `base` is the merge base.
            own_parents = [commit_on(run, ours, base)?, commit_on(run, theirs, base)?];
            args.extend(own_parents.iter().map(String::as_str));
        }
        Some(base) => args.extend(["--merge-base", base, ours, theirs]),
        None => args.extend([ours, theirs]),
    }
    read_merge_tree(&run(&GitStep {
        args: &args,
        ..Default::default()
    })?)
}

/// A throwaway commit with the tree of `commit` and `base` as its only parent.
fn commit_on(run: RunGit<'_>, commit: &str, base: &str) -> Result<String, Refusal> {
    let tree = format!("{commit}^{{tree}}");
    let output = succeed(
        run,
        &GitStep {
            args: &["commit-tree", &tree, "-p", base, "-m", "side"],
            ..Default::default()
        },
    )?;
    Ok(first_line(&output))
}

fn read_merge_tree(output: &Output) -> Result<VirtualMerge, Refusal> {
    let clean = match output.status.code() {
        Some(0) => true,
        Some(1) => false,
        _ => return Err(failed(output)),
    };
    let stdout = String::from_utf8_lossy(&output.stdout);
    let mut fields = stdout.split_terminator('\0');
    let tree = fields
        .next()
        .filter(|tree| is_full_sha(tree))
        .map(str::to_owned);
    Ok(VirtualMerge {
        clean,
        tree,
        conflicts: if clean {
            Some(BTreeMap::new())
        } else {
            merge_tree_conflicts(fields)
        },
    })
}

fn merge_tree_conflicts<'a>(
    mut fields: impl Iterator<Item = &'a str>,
) -> Option<BTreeMap<String, DeliveryConflict>> {
    // The conflicted-files list names only staged paths, so it can name the
    // relocated file instead of the original. Git's structured conflict records
    // carry both names; use those rather than parsing the human-readable message.
    let staged: Vec<_> = fields
        .by_ref()
        .take_while(|field| !field.is_empty())
        .collect();
    let mut paths = BTreeMap::new();
    while let Some(count) = fields.next() {
        let count = count.parse::<usize>().ok()?;
        let conflict_paths: Vec<_> = fields.by_ref().take(count).collect();
        let kind = fields.next()?;
        let _message = fields.next()?;
        if kind.starts_with("CONFLICT (") {
            let conflict = if kind == "CONFLICT (contents)" {
                DeliveryConflict::Contents
            } else {
                DeliveryConflict::Other
            };
            for path in conflict_paths {
                let entry = paths.entry(path.to_owned()).or_insert(conflict);
                if conflict == DeliveryConflict::Other {
                    *entry = conflict;
                }
            }
        }
    }
    for path in staged {
        paths
            .entry(path.to_owned())
            .or_insert(DeliveryConflict::Other);
    }
    Some(paths)
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Entry {
    mode: String,
    object: String,
}

impl Entry {
    fn is_regular_file(&self) -> bool {
        self.mode.starts_with("100")
    }
}

/// The versions of one path in the merge base, on our side and on theirs.
type Stages = [Option<Entry>; 3];
type Unmerged = BTreeMap<Vec<u8>, Stages>;

/// Build the merge in a temporary index. No command here reads or writes a work
/// tree or looks at attributes, so none can start a filter or a merge driver
/// that the repository names.
fn merge_in_index(
    run: RunGit<'_>,
    base: Option<&str>,
    [ours, theirs]: [&str; 2],
) -> Result<VirtualMerge, Refusal> {
    let base = match base {
        Some(base) => base.to_owned(),
        None => merge_base(run, ours, theirs)?,
    };
    let scratch = git_commands::merge_scratch("prefrontal-index-")
        .map_err(|error| unavailable(io::Error::other(error)))?;
    let index = scratch.path().join("index");
    succeed(
        run,
        &in_index(
            &index,
            &[
                "read-tree",
                "-i",
                "-m",
                "--aggressive",
                "--no-sparse-checkout",
                &base,
                ours,
                theirs,
            ],
        ),
    )?;
    let listing = succeed(run, &in_index(&index, &["ls-files", "-u", "-z"]))?;
    let unmerged = read_unmerged(&listing.stdout)?;

    let mut conflicts = BTreeMap::new();
    let mut entries: Vec<(&[u8], Entry)> = Vec::new();
    let mut merged_texts = Vec::new();
    for (path, stages) in &unmerged {
        let conflict = if folder_takes_its_place(&unmerged, path) {
            // Git moves such a file aside under a new name; here it is left out.
            DeliveryConflict::Other
        } else if let Some(entry) = settled(stages) {
            entries.extend(entry.map(|entry| (path.as_slice(), entry.clone())));
            continue;
        } else if let Some(text) = merge_contents(run, scratch.path(), stages, [ours, theirs])? {
            let file = scratch
                .path()
                .join(format!("merged-{}", merged_texts.len()));
            std::fs::write(&file, &text.bytes).map_err(unavailable)?;
            merged_texts.push((path.as_slice(), text.mode, operand(&file)?));
            if text.clean {
                continue;
            }
            DeliveryConflict::Contents
        } else {
            entries.extend(stages[1].iter().map(|ours| (path.as_slice(), ours.clone())));
            DeliveryConflict::Other
        };
        conflicts.insert(String::from_utf8_lossy(path).into_owned(), conflict);
    }

    if !merged_texts.is_empty() {
        let files: String = merged_texts
            .iter()
            .map(|(_, _, file)| format!("{file}\n"))
            .collect();
        let hashed = succeed(
            run,
            &GitStep {
                args: &["hash-object", "-w", "--no-filters", "--stdin-paths"],
                input: Some(files.as_bytes()),
                index: None,
            },
        )?;
        let hashed = String::from_utf8_lossy(&hashed.stdout);
        let objects: Vec<_> = hashed.lines().collect();
        if objects.len() != merged_texts.len() {
            return Err(unreadable("hash-object"));
        }
        entries.extend(
            merged_texts
                .into_iter()
                .zip(objects)
                .map(|((path, mode, _), object)| {
                    let object = object.to_owned();
                    (path, Entry { mode, object })
                }),
        );
    }
    if !unmerged.is_empty() {
        let update = index_update(&unmerged, &entries);
        succeed(
            run,
            &GitStep {
                args: &["update-index", "-z", "--index-info"],
                index: Some(&index),
                input: Some(&update),
            },
        )?;
    }
    let tree = first_line(&succeed(run, &in_index(&index, &["write-tree"]))?);
    if !is_full_sha(&tree) {
        return Err(unreadable("write-tree"));
    }
    Ok(VirtualMerge {
        clean: conflicts.is_empty(),
        tree: Some(tree),
        conflicts: Some(conflicts),
    })
}

/// With several merge bases this is the one Git prints first.
fn merge_base(run: RunGit<'_>, ours: &str, theirs: &str) -> Result<String, Refusal> {
    let output = run(&GitStep {
        args: &["merge-base", ours, theirs],
        ..Default::default()
    })?;
    match output.status.code() {
        Some(0) => Ok(first_line(&output)),
        // The words with which `merge-tree` refuses these.
        Some(1) if output.stdout.is_empty() && output.stderr.is_empty() => Err(Refusal::new(
            MERGE_FAILED,
            "fatal: refusing to merge unrelated histories",
        )),
        _ => Err(failed(&output)),
    }
}

/// Read `<mode> <object> <stage>\t<path>` records, ended by NULs.
fn read_unmerged(listing: &[u8]) -> Result<Unmerged, Refusal> {
    let mut unmerged = Unmerged::new();
    for record in listing
        .split(|byte| *byte == 0)
        .filter(|record| !record.is_empty())
    {
        let (stage, entry, path) = (|| {
            let tab = record.iter().position(|byte| *byte == b'\t')?;
            let mut facts = std::str::from_utf8(&record[..tab]).ok()?.split(' ');
            let entry = Entry {
                mode: facts.next()?.to_owned(),
                object: facts.next()?.to_owned(),
            };
            let stage = facts.next()?.parse::<usize>().ok()?;
            ((1..=3).contains(&stage)).then(|| (stage, entry, record[tab + 1..].to_vec()))
        })()
        .ok_or_else(|| unreadable("ls-files"))?;
        unmerged.entry(path).or_default()[stage - 1] = Some(entry);
    }
    Ok(unmerged)
}

/// The outcome where at most one side changed the path, `Some(None)` for a
/// deletion. `read-tree` leaves even these open where a file and a folder of
/// the same name meet.
fn settled([base, ours, theirs]: &Stages) -> Option<Option<&Entry>> {
    if ours == theirs || base == theirs {
        Some(ours.as_ref())
    } else if base == ours {
        Some(theirs.as_ref())
    } else {
        None
    }
}

/// Whether the merge has a folder where this path is a file.
fn folder_takes_its_place(unmerged: &Unmerged, path: &[u8]) -> bool {
    if settled(&unmerged[path]) == Some(None) {
        return false;
    }
    let folder = [path, b"/"].concat();
    unmerged
        .range(folder.clone()..)
        .take_while(|(below, _)| below.starts_with(&folder))
        .any(|(_, stages)| settled(stages) != Some(None))
}

struct MergedText {
    mode: String,
    bytes: Vec<u8>,
    clean: bool,
}

/// Merge a text file that both sides changed. `None` when it isn't one in all
/// three versions, or the sides disagree on its mode.
fn merge_contents(
    run: RunGit<'_>,
    scratch: &Path,
    stages: &Stages,
    [our_name, their_name]: [&str; 2],
) -> Result<Option<MergedText>, Refusal> {
    let [Some(base), Some(ours), Some(theirs)] = stages else {
        return Ok(None);
    };
    if ours.mode != theirs.mode || !ours.is_regular_file() || !base.is_regular_file() {
        return Ok(None);
    }
    let wanted = format!("{}\n{}\n{}\n", ours.object, base.object, theirs.object);
    let read = succeed(
        run,
        &GitStep {
            args: &["cat-file", "--batch"],
            input: Some(wanted.as_bytes()),
            index: None,
        },
    )?;
    let versions = read_blobs(&read.stdout).ok_or_else(|| unreadable("cat-file"))?;
    if versions
        .iter()
        .any(|text| text[..text.len().min(BINARY_PROBE)].contains(&0))
    {
        return Ok(None);
    }
    let mut files = Vec::new();
    for (name, text) in ["ours", "base", "theirs"].iter().zip(versions) {
        let file = scratch.join(name);
        std::fs::write(&file, text).map_err(unavailable)?;
        files.push(operand(&file)?);
    }
    let output = run(&GitStep {
        args: &[
            "merge-file",
            "-p",
            "-q",
            "-L",
            our_name,
            "-L",
            "base",
            "-L",
            their_name,
            &files[0],
            &files[1],
            &files[2],
        ],
        ..Default::default()
    })?;
    // The exit code counts the conflicts, up to 127.
    let clean = match output.status.code() {
        Some(0) => true,
        Some(1..=127) => false,
        _ => return Err(failed(&output)),
    };
    Ok(Some(MergedText {
        mode: ours.mode.clone(),
        bytes: output.stdout,
        clean,
    }))
}

/// Read three `<object> blob <size>\n<contents>\n` records.
fn read_blobs(mut answer: &[u8]) -> Option<[&[u8]; 3]> {
    let mut blobs = [&[][..]; 3];
    for blob in &mut blobs {
        let end = answer.iter().position(|byte| *byte == b'\n')?;
        let header = std::str::from_utf8(&answer[..end]).ok()?;
        let (_, size) = header.split_once(" blob ")?;
        let contents = &answer[end + 1..];
        let size = size.parse::<usize>().ok()?;
        *blob = contents.get(..size)?;
        answer = contents.get(size + 1..)?;
    }
    Some(blobs)
}

/// What `update-index --index-info` reads: drop every unmerged path, then add
/// what the merge has there. Mode 0 drops a path.
fn index_update(unmerged: &Unmerged, entries: &[(&[u8], Entry)]) -> Vec<u8> {
    let mut update = Vec::new();
    let mut record = |mode: &str, object: &str, path: &[u8]| {
        update.extend_from_slice(format!("{mode} {object}\t").as_bytes());
        update.extend_from_slice(path);
        update.push(0);
    };
    for (path, stages) in unmerged {
        for entry in stages.iter().flatten().take(1) {
            record("0", &"0".repeat(entry.object.len()), path);
        }
    }
    for (path, entry) in entries {
        record(&entry.mode, &entry.object, path);
    }
    update
}

fn in_index<'a>(index: &'a Path, args: &'a [&'a str]) -> GitStep<'a> {
    GitStep {
        args,
        index: Some(index),
        input: None,
    }
}

fn succeed(run: RunGit<'_>, step: &GitStep<'_>) -> Result<Output, Refusal> {
    let output = run(step)?;
    if output.status.success() {
        Ok(output)
    } else {
        Err(failed(&output))
    }
}

fn failed(output: &Output) -> Refusal {
    Refusal::new(MERGE_FAILED, git_failure(output))
}

fn unreadable(command: &str) -> Refusal {
    Refusal::new(MERGE_FAILED, format!("git {command}: unexpected output"))
}

fn unavailable(error: io::Error) -> Refusal {
    Refusal::new("git_unavailable", error.to_string())
}

fn first_line(output: &Output) -> String {
    let text = String::from_utf8_lossy(&output.stdout);
    text.lines().next().unwrap_or_default().trim().to_owned()
}

fn operand(path: &Path) -> Result<String, Refusal> {
    prefrontal_process::git_path(path)
        .to_str()
        .map(str::to_owned)
        .ok_or_else(|| Refusal::new("git_unavailable", "scratch folder path is not UTF-8"))
}

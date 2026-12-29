//! Private launch inputs are copied only where the worker's Git rules keep them out of commits.

use crate::op_error::ManagerOpError;
use crate::worktree::{
    launch_input_cap_reason, launch_input_growth_reason, HydrationOmission, LAUNCH_INPUT_TOTAL_CAP,
};
use prefrontal_process::Command;
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Path, PathBuf},
};

mod commit_destination;
#[cfg(any(test, feature = "test-support"))]
pub use commit_destination::test_hook::observe_commit_check_for_tests;

const MAX_FILES: usize = 20;

pub struct Attachment {
    root: PathBuf,
    source: PathBuf,
    relative: PathBuf,
    size: u64,
}

fn refusal(code: &'static str, detail: impl std::fmt::Display) -> ManagerOpError {
    ManagerOpError {
        code,
        message: format!("{code}: {detail}; no worker was launched"),
    }
}

pub fn read(root: &Path, list: &Value) -> Result<Vec<Attachment>, ManagerOpError> {
    read_with_budget(
        root,
        list,
        &BTreeMap::new(),
        &mut Vec::new(),
        &Default::default(),
        None,
    )
}

fn read_with_budget(
    root: &Path,
    list: &Value,
    named: &BTreeMap<PathBuf, u64>,
    skipped: &mut Vec<HydrationOmission>,
    carried: &crate::internal_docs::LaunchDocs,
    waiting: Option<&mut Option<tokio::sync::watch::Receiver<()>>>,
) -> Result<Vec<Attachment>, ManagerOpError> {
    let mut remaining = LAUNCH_INPUT_TOTAL_CAP - named.values().sum::<u64>();
    let paths = list.as_array().ok_or_else(|| {
        ManagerOpError::invalid(
            "attach must be a list of file paths, absolute or relative to the repository root",
        )
    })?;
    if paths.len() > MAX_FILES {
        return Err(refusal("attach_file_limit", "attach limit is 20 files"));
    }
    let canonical_root = root
        .canonicalize()
        .map_err(|e| refusal("attach_outside_root", e))?;
    let mut seen = BTreeSet::new();
    let source_root = crate::internal_docs::open_root(&canonical_root)
        .map_err(|e| refusal("attach_outside_root", e))?;
    let mut attachments = Vec::new();
    let mut deferred = None;
    for path in paths {
        crate::call_keepalive::blocking::check().map_err(ManagerOpError::store)?;
        let path = path.as_str().ok_or_else(|| {
            ManagerOpError::invalid(
                "attach must be a list of file paths, absolute or relative to the repository root",
            )
        })?;
        // A relative attach path resolves against the launch repository root,
        // the same root the worker checkout is made from.
        let owned;
        let input = if Path::new(path).is_absolute() {
            Path::new(path)
        } else {
            owned = canonical_root.join(path);
            owned.as_path()
        };
        // Translate the old `.cortexkit/alfonso` name only inside the checkout.
        // That component pair can also occur in the checkout's absolute path.
        let resolved = [root, canonical_root.as_path()]
            .into_iter()
            .find_map(|prefix| {
                let relative = input.strip_prefix(prefix).ok()?;
                let translated = prefrontal_core::stored_path::resolve_stored_path(relative);
                (translated != relative).then(|| prefix.join(translated))
            })
            .unwrap_or_else(|| input.to_path_buf());
        // Subscribe before opening so publication cannot finish between the failed read and
        // finding its writer. Other missing files must still fail immediately.
        let mut publication = waiting.as_ref().and_then(|_| {
            let relative = resolved
                .strip_prefix(&canonical_root)
                .or_else(|_| resolved.strip_prefix(root))
                .ok()?;
            if !crate::internal_docs::is_carried_path(relative.to_str()?) {
                return None;
            }
            crate::internal_docs::pending_publication(&source_root, relative)
        });
        let mut missing = |path: &Path, error: std::io::Error| {
            let refused = refusal("attach_missing", format!("{path:?}: {error}"));
            if error.kind() == std::io::ErrorKind::NotFound {
                if let Some(publication) = publication.take() {
                    deferred.get_or_insert((refused, publication));
                    return Ok(());
                }
            }
            Err(refused)
        };
        let source = match resolved.canonicalize() {
            Ok(source) => source,
            Err(error) => {
                missing(&resolved, error)?;
                continue;
            }
        };
        let relative = source
            .strip_prefix(&canonical_root)
            .map_err(|_| {
                refusal(
                    "attach_outside_root",
                    format!("{path:?} resolves outside {}", canonical_root.display()),
                )
            })?
            .to_path_buf();
        #[cfg(windows)]
        let relative = match relative.to_str() {
            Some(path) => PathBuf::from(prefrontal_process::git_relative_key(path).as_ref()),
            None => relative,
        };
        if relative.as_os_str().is_empty() {
            return Err(refusal(
                "attach_not_file",
                format!("{path:?} is not a regular file"),
            ));
        }
        let metadata = match crate::internal_docs::open_relative_file(&source_root, &relative)
            .and_then(|file| file.metadata())
        {
            Ok(metadata) => metadata,
            Err(error) => {
                missing(&source, error)?;
                continue;
            }
        };
        if !metadata.is_file() {
            return Err(refusal(
                "attach_not_file",
                format!("{path:?} is not a regular file"),
            ));
        }
        if !seen.insert(relative.clone()) {
            continue;
        }
        check_continued_doc(&canonical_root, &relative, carried)?;
        let size = metadata.len();
        // The attachment can use space reserved for this file by the task prompt or addendum.
        let available = remaining + named.get(&relative).copied().unwrap_or(0);
        if let Some(reason) = launch_input_cap_reason(size, available) {
            skipped.push(HydrationOmission::new(
                relative.to_string_lossy(),
                Some(size),
                reason,
            ));
            continue;
        }
        remaining = available - size;
        attachments.push(Attachment {
            root: canonical_root.clone(),
            source,
            relative,
            size,
        });
    }
    if let Some((error, publication)) = deferred {
        if let Some(waiting) = waiting {
            *waiting = Some(publication);
        }
        return Err(error);
    }
    Ok(attachments)
}

pub(crate) fn check_continued_doc(
    root: &Path,
    relative: &Path,
    carried: &crate::internal_docs::LaunchDocs,
) -> Result<(), ManagerOpError> {
    let Some(doc) = relative.to_str().and_then(|path| carried.get(path)) else {
        return Ok(());
    };
    let code = "internal_doc_input_refused";
    let main_size = match doc.differing_size(root, relative) {
        Ok(Some(size)) => size,
        Ok(None) => return Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(refusal(code, format!("{}: the continued worker has its own file here ({} bytes), and the attached main-checkout copy couldn't be read to compare: {error}. Nothing was launched; fix the file or drop the attachment.", relative.display(), doc.size()))),
    };
    Err(refusal(code, format!(
        "{}: the attached main-checkout file ({main_size} bytes) differs from the continued worker's own file ({} bytes). Nothing was launched. Drop the attachment to keep the worker's file, or rename one of them.",
        relative.display(), doc.size(),
    )))
}

pub fn paths(attachments: &[Attachment]) -> Value {
    serde_json::json!(attachments
        .iter()
        .map(|a| a.source.to_string_lossy().into_owned())
        .collect::<Vec<_>>())
}

pub fn brief_line(attachments: &[Attachment]) -> String {
    if attachments.is_empty() {
        return String::new();
    }
    format!(
        "\nAttached files (worktree-relative): {}.\n",
        attachments
            .iter()
            .map(|a| format!("{:?}", a.relative.to_string_lossy()))
            .collect::<Vec<_>>()
            .join(", ")
    )
}

pub fn validate_destination(
    worktree: &Path,
    attachments: &[Attachment],
) -> Result<(), ManagerOpError> {
    if attachments.is_empty() {
        return Ok(());
    }
    let mut command = Command::git();
    command
        .current_dir(worktree)
        .args(["--literal-pathspecs", "ls-files", "-z", "--"])
        .args(attachments.iter().map(|attachment| &attachment.relative));
    #[cfg(test)]
    DESTINATION_GIT_CALLS.set(DESTINATION_GIT_CALLS.get() + 1);
    let tracked =
        crate::call_keepalive::blocking::output(command).map_err(ManagerOpError::store)?;
    if !tracked.status.success() {
        return Err(ManagerOpError::store(
            "cannot inspect tracked attachment path",
        ));
    }
    let mut input = Vec::new();
    let mut checks = Vec::with_capacity(attachments.len());
    for attachment in attachments {
        let path = &attachment.relative;
        let name = path.as_os_str().as_encoded_bytes();
        if tracked.stdout.split(|byte| *byte == 0).any(|tracked| {
            tracked == name
                || tracked
                    .strip_prefix(name)
                    .is_some_and(|rest| rest.starts_with(b"/"))
        }) {
            checks.push(Err(refusal("attach_tracked_path", path.display())));
            continue;
        }
        // A symlink or the repository's `.git` directory must never become a copy target:
        // writing private text there could alter files outside the worker's checkout.
        let mut target = worktree.to_path_buf();
        let unsafe_path = path.components().any(|component| {
            target.push(component);
            component.as_os_str() == ".git"
                || fs::symlink_metadata(&target).is_ok_and(|m| m.file_type().is_symlink())
        });
        if unsafe_path {
            checks.push(Err(unsafe_target(path)));
            continue;
        }
        // Prefix with `./` so a leading ':' is a filename, not Git pathspec magic.
        // Unlike `ls-files`, `check-ignore` rejects the global literal-pathspec option.
        input.extend_from_slice(b"./");
        input.extend_from_slice(name);
        input.push(0);
        checks.push(Ok(path));
    }
    let mut output = Vec::new();
    if !input.is_empty() {
        let mut command = Command::git();
        command
            .current_dir(worktree)
            .args(["check-ignore", "-z", "--stdin"]);
        #[cfg(test)]
        DESTINATION_GIT_CALLS.set(DESTINATION_GIT_CALLS.get() + 1);
        let ignored = crate::call_keepalive::blocking::output_with_input(command, &input)
            .map_err(ManagerOpError::store)?;
        if ignored.status.success() {
            output = ignored.stdout;
        }
    }
    let ignored = output
        .split(|byte| *byte == 0)
        .filter_map(|line| line.strip_prefix(b"./"))
        .collect::<BTreeSet<_>>();
    // Keep refusals in attachment order, independent of Git's index order.
    for check in checks {
        let path = check?;
        if !ignored.contains(path.as_os_str().as_encoded_bytes()) {
            return Err(not_ignored(path));
        }
    }
    Ok(())
}

#[cfg(test)]
thread_local! {
    static DESTINATION_GIT_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn unsafe_target(path: &Path) -> ManagerOpError {
    refusal(
        "attach_would_commit",
        format!("{} has an unsafe copy target", path.display()),
    )
}

fn not_ignored(path: &Path) -> ManagerOpError {
    refusal(
        "attach_would_commit",
        format!("{} is not ignored in the worktree", path.display()),
    )
}

pub fn copy(
    worktree: &Path,
    attachments: &[Attachment],
) -> Result<Vec<HydrationOmission>, ManagerOpError> {
    crate::call_keepalive::blocking::check().map_err(ManagerOpError::store)?;
    ensure_sidekick_answers_ignore(worktree, attachments)?;
    validate_destination(worktree, attachments)?;
    let mut skipped = Vec::new();
    let mut paths = Vec::new();
    for attachment in attachments {
        crate::call_keepalive::blocking::check().map_err(ManagerOpError::store)?;
        let relative = &attachment.relative;
        let path = relative.to_string_lossy().into_owned();
        let grew_to = crate::worktree::copy_launch_attachment(
            &attachment.root,
            worktree,
            relative,
            attachment.size,
        )
        .map_err(ManagerOpError::store)?;
        if let Some(size) = grew_to {
            skipped.push(HydrationOmission::new(
                path,
                Some(size),
                launch_input_growth_reason(size),
            ));
        } else {
            paths.push(path);
        }
    }
    validate_destination(worktree, attachments)?;
    if !paths.is_empty() {
        // Attachments are owner inputs, so unchanged copies should not look like worker output.
        crate::worktree::record_hydrated_files(&worktree.to_string_lossy(), &paths)
            .map_err(ManagerOpError::store)?;
    }
    Ok(skipped)
}

/// Recreate the sidekick-answers ignore rule in a fresh worktree before the
/// would-commit check runs. The source checkout's
/// `.cortexkit/sidekick-answers/.gitignore` is itself ignored, so Git never
/// commits it and `git worktree add` never checks it out; without this step an
/// attach of a saved answer looks like a file that would show up in
/// `git status` and is refused. Only the writer's directory is handled here:
/// every other path still has to be ignored by the worktree's own committed
/// rules, so the check is not weakened for anything else.
fn ensure_sidekick_answers_ignore(
    worktree: &Path,
    attachments: &[Attachment],
) -> Result<(), ManagerOpError> {
    let needs = attachments.iter().any(|attachment| {
        attachment
            .relative
            .starts_with(crate::sidekick_answers::DIRECTORY)
    });
    if !needs {
        return Ok(());
    }
    // A symlink on the way to the answers directory would make the copy target
    // unsafe. Leave the directory alone and let `validate_destination` refuse
    // with the unsafe-target message instead of writing through the link.
    let mut target = worktree.to_path_buf();
    for component in Path::new(crate::sidekick_answers::DIRECTORY).components() {
        target.push(component);
        if fs::symlink_metadata(&target).is_ok_and(|m| m.file_type().is_symlink()) {
            return Ok(());
        }
    }
    crate::sidekick_answers::ensure_ignored(worktree).map_err(ManagerOpError::store)?;
    Ok(())
}

pub fn recorded_list(
    task: &prefrontal_core::manager::task_record::ManagerTaskRecord,
) -> Option<Value> {
    serde_json::from_str::<Value>(task.initial_prompt_json.as_deref()?)
        .ok()?
        .get("workAttachments")
        .cloned()
}

pub fn restore(
    worktree: &crate::worktree::TaskWorktree,
    list: Option<&Value>,
    mut prompt: Option<String>,
    addendum: Option<&str>,
) -> Result<(Option<String>, Vec<HydrationOmission>), String> {
    let Some(list) = list else {
        return Ok((prompt, Vec::new()));
    };
    let named = crate::worktree::launch_named_inputs(
        &worktree.repo_root,
        prompt.as_deref(),
        addendum,
        &BTreeSet::new(),
    );
    let mut skipped = Vec::new();
    let files = read_with_budget(
        Path::new(&worktree.repo_root),
        list,
        &named,
        &mut skipped,
        &Default::default(),
        None,
    )
    .map_err(|error| error.message)?;
    let copy_skipped = copy(Path::new(&worktree.path), &files).map_err(|error| error.message)?;
    let bytes = files
        .iter()
        .filter(|file| {
            !copy_skipped
                .iter()
                .any(|entry| entry.path() == file.relative.to_string_lossy())
        })
        .map(|file| file.size)
        .sum::<u64>();
    skipped.extend(copy_skipped);
    if let Some(raw) = &mut prompt {
        let mut body: Value = serde_json::from_str(raw).map_err(|error| error.to_string())?;
        body[crate::worktree::HYDRATION_ATTACHED_BYTES] = serde_json::json!(bytes);
        *raw = body.to_string();
    }
    Ok((prompt, skipped))
}

/// Each accepted attachment's path and byte count for the launch reply.
pub fn accepted_files(attachments: &[Attachment]) -> Vec<(String, u64)> {
    attachments
        .iter()
        .map(|a| (a.relative.to_string_lossy().into_owned(), a.size))
        .collect()
}

/// Read and check attachments without creating the worker checkout. Each uses
/// any budget already reserved for the same file by the task prompt or addendum.
pub(crate) fn preflight(
    worktree: &crate::worktree::TaskWorktree,
    list: &Value,
    prompt: Option<&str>,
    addendum: Option<&str>,
    carried: &crate::internal_docs::LaunchDocs,
    waiting: &mut Option<tokio::sync::watch::Receiver<()>>,
) -> Result<(Vec<Attachment>, Vec<HydrationOmission>), ManagerOpError> {
    crate::call_keepalive::blocking::check().map_err(ManagerOpError::store)?;
    let named = if list.as_array().is_some_and(|paths| !paths.is_empty()) {
        crate::worktree::launch_named_inputs(
            &worktree.repo_root,
            prompt,
            addendum,
            &carried.keys().cloned().collect(),
        )
    } else {
        Default::default()
    };
    let mut skipped = Vec::new();
    let attachments = read_with_budget(
        Path::new(&worktree.repo_root),
        list,
        &named,
        &mut skipped,
        carried,
        Some(waiting),
    )?;
    commit_destination::validate(worktree, &attachments)?;
    Ok((attachments, skipped))
}
#[cfg(test)]
mod rename_tests {
    use super::*;

    #[test]
    fn stored_old_prefix_attachment_opens_renamed_file_without_old_fallback() {
        let scratch = prefrontal_test_support::ScratchDir::new("renamed-attachment");
        let root = scratch.path().canonicalize().unwrap();
        let old = root.join(".cortexkit/alfonso/brief.md");
        let new = root.join(".cortexkit/prefrontal/brief.md");
        std::fs::create_dir_all(new.parent().unwrap()).unwrap();
        std::fs::create_dir_all(old.parent().unwrap()).unwrap();
        std::fs::write(&new, "renamed input").unwrap();
        std::fs::write(&old, "stale input").unwrap();
        let attachments = read(&root, &serde_json::json!([old])).unwrap();
        assert_eq!(attachments[0].source, new);
        assert_eq!(attachments[0].size, b"renamed input".len() as u64);
        std::fs::remove_file(&new).unwrap();
        assert!(
            read(&root, &serde_json::json!([new])).is_err(),
            "a new path must not fall back to the old file"
        );
    }
}

#[cfg(test)]
mod copy_tests {
    use super::*;

    #[test]
    fn copying_two_ignored_attachments_checks_git_twice_per_pass_not_per_file() {
        let root = prefrontal_test_support::ScratchDir::new("attach-batched-checks");
        let source = root.join("source");
        let worker = root.join("worker");
        fs::create_dir(&source).unwrap();
        fs::create_dir(&worker).unwrap();
        assert!(Command::git()
            .current_dir(&worker)
            .args(["init", "-q"])
            .status()
            .unwrap()
            .success());
        // Spaces and glob metacharacters must survive Git's NUL-delimited answers literally.
        let files = ["notes a.txt", "notes [b].txt"];
        fs::write(worker.join(".git/info/exclude"), "notes*.txt\n").unwrap();
        for name in files {
            fs::write(source.join(name), name).unwrap();
        }
        let files = read(&source, &serde_json::json!(files)).unwrap();
        assert!(copy(&worker, &files).unwrap().is_empty());
        assert_eq!(DESTINATION_GIT_CALLS.get(), 4);
        for name in ["notes a.txt", "notes [b].txt"] {
            assert_eq!(fs::read_to_string(worker.join(name)).unwrap(), name);
        }
    }
}

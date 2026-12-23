use super::{
    core_git_command, git_failure, hex_digest, hydration_fs, record_hydrated_files, run_core_git,
    HydrationStrategy, WorktreesConfig, CORE_GIT_TIMEOUT,
};
use cortexkit_worktree_include::{select, ListError, Options, Selection};
use sha2::{Digest, Sha256};
use std::{collections::HashSet, fs, io, path::Path, time::Instant};
#[cfg(unix)]
use std::{fs::OpenOptions, os::unix::fs::OpenOptionsExt};

const LIST: &str = ".worktreeinclude";
const EXAMPLE_LIMIT: usize = 5;

/// Pool slots identify copy/setup configuration, not the live contents of its inputs.
pub fn hydration_config_digest(
    config: &WorktreesConfig,
    repo_root: &str,
) -> Result<String, String> {
    let mut copy = config.hydrate_copy.clone();
    copy.sort();
    let mut exclude = config.hydrate_exclude.clone();
    exclude.sort();
    let path = Path::new(repo_root).join(LIST);
    let read = || {
        #[cfg(unix)]
        let mut file = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(&path)?;
        #[cfg(windows)]
        let mut file = crate::internal_docs::open_relative_file(
            &crate::internal_docs::open_root(Path::new(repo_root))?,
            Path::new(LIST),
        )?;
        if !file.metadata()?.is_file() {
            return Err(io::Error::from(io::ErrorKind::InvalidInput));
        }
        let mut hash = Sha256::new();
        io::copy(&mut file, &mut hash)?;
        Ok(hex_digest(&hash.finalize().into()))
    };
    let file_digest = match read() {
        Ok(digest) => digest,
        Err(error) if error.kind() == io::ErrorKind::NotFound => String::new(),
        Err(error) => return Err(format!("read hydration config {}: {error}", path.display())),
    };
    let normalized = format!(
        "enabled={};strategy={:?};copy={:?};exclude={:?};hydrate_file={file_digest}",
        config.hydrate_enabled_for(repo_root),
        config.hydrate_strategy,
        copy,
        exclude
    );
    Ok(hex_digest(&Sha256::digest(normalized.as_bytes()).into()))
}

fn selection(root: &Path) -> Option<Result<Selection, ListError>> {
    if fs::symlink_metadata(root.join(LIST)).is_err_and(|err| err.kind() == io::ErrorKind::NotFound)
    {
        return None;
    }
    Some(select(root, &Options::default()))
}

pub(crate) fn selection_notice(repo_root: &str) -> Option<String> {
    let selected = match selection(Path::new(repo_root))? {
        Ok(selected) => selected,
        Err(error) => return Some(list_error_notice(&error)),
    };
    let count = selected.selected.len();
    let mut notice = format!(
        ".worktreeinclude: {count} file(s) selected; they are copied when the checkout is prepared"
    );
    append_skips(&mut notice, &selected);
    Some(notice)
}

#[derive(Debug, Default)]
pub struct Hydration {
    copied: Vec<String>,
    failed: usize,
    failure_examples: Vec<String>,
    notice: String,
}

impl Hydration {
    fn fail(&mut self, message: String) {
        self.failed += 1;
        if self.failure_examples.len() < EXAMPLE_LIMIT {
            self.failure_examples.push(message);
        }
    }

    pub fn notice(&self) -> &str {
        &self.notice
    }

    pub(crate) fn copy_failure_notice(&self) -> Option<&str> {
        (self.failed > 0).then_some(&self.notice)
    }
}

pub fn hydrate(repo_root: &str, worktree: &str) -> Option<Hydration> {
    let root = Path::new(repo_root);
    let mut outcome = Hydration::default();
    let selected = match selection(root)? {
        Ok(selected) => selected,
        Err(error) => {
            outcome.notice = list_error_notice(&error);
            return Some(outcome);
        }
    };
    if !selected.selected.is_empty() {
        if let Err(error) = copy_selected(root, worktree, &selected, &mut outcome) {
            outcome.fail(error);
        }
    }
    let copied = outcome.copied.len();
    outcome.notice =
        format!(".worktreeinclude: copied {copied} file(s) from the project's checkout");
    append_skips(&mut outcome.notice, &selected);
    if outcome.failed > 0 {
        outcome.notice.push_str(&format!(
            "\n.worktreeinclude: {} file(s) not copied: {}",
            outcome.failed,
            outcome.failure_examples.join("; ")
        ));
    }
    Some(outcome)
}

fn list_error_notice(error: &ListError) -> String {
    format!(".worktreeinclude couldn't be read, so no listed files were copied: {error}. Fix the list in the project's checkout; this checkout starts without them.")
}

fn append_skips(notice: &mut String, selection: &Selection) {
    let count = selection.skipped.len();
    if count > 0 {
        let examples = selection
            .skipped
            .iter()
            .take(EXAMPLE_LIMIT)
            .map(|entry| format!("{:?} ({:?})", entry.path, entry.reason))
            .collect::<Vec<_>>()
            .join(", ");
        notice.push_str(&format!(
            "\n.worktreeinclude: {count} listed file(s) skipped (links, outside the checkout, not regular files or non-UTF-8 paths), such as {examples}"
        ));
    }
}

fn copy_selected(
    root: &Path,
    worktree: &str,
    selection: &Selection,
    outcome: &mut Hydration,
) -> Result<(), String> {
    let src = hydration_fs::Root::open(root).map_err(|error| error.to_string())?;
    let dst = hydration_fs::Root::open(Path::new(worktree)).map_err(|error| error.to_string())?;
    let ignored = ignored_destinations(worktree, selection)?;
    for file in &selection.selected {
        let relative = &file.path;
        if !ignored.contains(relative.as_bytes()) {
            outcome.fail(format!(
                "{relative:?}: git doesn't ignore this path in the worker's checkout, so it isn't copied there"
            ));
            continue;
        }
        match copy_regular(&src, &dst, Path::new(relative)) {
            Ok(true) => outcome.copied.push(relative.clone()),
            Ok(false) => outcome.fail(format!(
                "{relative:?}: already exists in the worker's checkout and was left unchanged"
            )),
            Err(error) => outcome.fail(format!("{relative:?}: {error}")),
        }
    }
    if !outcome.copied.is_empty() {
        record_hydrated_files(worktree, &outcome.copied)?;
    }
    Ok(())
}

fn copy_regular(
    src: &hydration_fs::Root,
    dst: &hydration_fs::Root,
    relative: &Path,
) -> io::Result<bool> {
    let source = src.path().join(relative);
    let destination = dst.path().join(relative);
    let (source_dir, name) = src.parent(&source, false)?;
    let (destination_dir, destination_name) = dst.parent(&destination, true)?;
    // The shared copier reopens the source relative to the held directory and
    // checks the file type on the opened descriptor before reading any bytes.
    hydration_fs::copy_file(
        &source_dir,
        &name,
        &source,
        &destination_dir,
        &destination_name,
        &destination,
        HydrationStrategy::CopyOnWrite,
        hydration_fs::FileCopy::Merge,
    )
}

// The worker may start from a different commit than the project root. Check
// its index and ignore rules before putting any private bytes there.
fn ignored_destinations(worktree: &str, selection: &Selection) -> Result<HashSet<Vec<u8>>, String> {
    let mut input = Vec::new();
    for file in &selection.selected {
        input.extend_from_slice(file.path.as_bytes());
        input.push(0);
    }
    let mut command = core_git_command(worktree);
    command.args(["check-ignore", "-z", "--stdin"]);
    let output = run_core_git(command, Some(&input), Instant::now() + CORE_GIT_TIMEOUT)
        .map_err(|error| format!("git check-ignore: {error}"))?;
    match output.status.code() {
        Some(0 | 1) => Ok(output
            .stdout
            .split(|&byte| byte == 0)
            .filter(|path| !path.is_empty())
            .map(<[u8]>::to_vec)
            .collect()),
        _ => Err(format!("git check-ignore: {}", git_failure(&output))),
    }
}

#[cfg(test)]
#[path = "worktree_include/tests.rs"]
mod tests;

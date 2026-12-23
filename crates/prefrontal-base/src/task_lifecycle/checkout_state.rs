use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::MODULE_ID;
use serde_json::{json, Value};

use super::work_prompt_items::git_probe_off_runtime;
use crate::internal_docs::CARRIED_ROOTS;
use crate::llm_runner_consumer::BROCA_MASON_WORKLOAD;
use crate::work_run_state::task_workload;
use crate::worktree::task_checkout::{parse_worktree, read_worktree_git};
use crate::worktree::{is_mason_worktree_eligible, TaskWorktree};

#[cfg(test)]
mod tests;

const COMMIT_LIMIT: usize = 20;
const STATUS_LIMIT: usize = 30;
const CARRIED_LIMIT: usize = 30;
/// Bounds the directory walk so a huge copied folder can't delay the mason's first message.
const CARRIED_WALK_LIMIT: usize = 5_000;

pub(super) async fn mason_checkout_state(task: &ManagerTaskRecord) -> Option<String> {
    if !task
        .agent
        .as_deref()
        .is_some_and(is_mason_worktree_eligible)
        && task_workload(task).as_deref() != Some(BROCA_MASON_WORKLOAD)
    {
        return None;
    }
    let result = match parse_worktree(task) {
        Some(worktree) => git_probe_off_runtime(move || read_checkout_state(&worktree))
            .await
            .unwrap_or_else(|| Err("checkout state probe did not complete".into())),
        None => Err("checkout metadata is unavailable".into()),
    };
    match result {
        Ok(block) => Some(block),
        Err(error) => {
            eprintln!(
                "[{MODULE_ID}] WARN: could not read Mason checkout state for {}: {error}",
                task.background_task_id
            );
            None
        }
    }
}

pub(super) fn attach_checkout_state(payload: &mut Value, block: Option<&str>) {
    if let Some((block, parts)) = block.zip(payload.get_mut("parts").and_then(Value::as_array_mut))
    {
        parts.push(json!({"type": "text", "text": format!("\n{block}")}));
    }
}

fn read_checkout_state(worktree: &TaskWorktree) -> Result<String, String> {
    let git = |args: &[&str]| read_worktree_git(worktree, args);
    let branch = git(&["rev-parse", "--abbrev-ref", "HEAD"])?;
    let head = git(&[
        "log",
        "-1",
        "--no-show-signature",
        "--format=%H%n%h %s",
        "HEAD",
        "--",
    ])?;
    let (head_sha, head_label) = head.split_once('\n').ok_or("git log did not return HEAD")?;
    let (base, commits, more_commits) = if head_sha == worktree.base_sha {
        (head_label.to_owned(), String::new(), 0)
    } else {
        checkout_commit_history(worktree, head_sha)?
    };
    let status = git(&["status", "--short", "--untracked-files=all"])?;
    let (carried, more_carried) = carried_files(Path::new(&worktree.path));
    let mut block = render_checkout_state(
        branch.trim(),
        base.trim_end(),
        head_label.trim_end(),
        &commits,
        more_commits,
        &status,
    );
    if !carried.is_empty() {
        block.push_str("\nInternal documents copied into your checkout (git-ignored, so git status doesn't list them):");
        for path in &carried {
            let _ = write!(block, "\n{path}");
        }
        if more_carried > 0 {
            let _ = write!(block, "\nand {more_carried} more files");
        }
    }
    Ok(block)
}

/// Lists the files under the internal-docs roots that launch copied into the checkout. They are
/// git-ignored, so the status above never shows them, and without this list a worker whose brief
/// names such a file can't tell that it is already there.
fn carried_files(checkout: &Path) -> (Vec<String>, usize) {
    let mut files = Vec::new();
    let mut stack: Vec<PathBuf> = CARRIED_ROOTS
        .iter()
        .map(|root| checkout.join(root))
        .collect();
    'walk: while let Some(dir) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            if files.len() >= CARRIED_WALK_LIMIT {
                break 'walk;
            }
            let Ok(kind) = entry.file_type() else {
                continue;
            };
            let path = entry.path();
            if kind.is_dir() {
                stack.push(path);
            } else if kind.is_file() {
                if let Ok(relative) = path.strip_prefix(checkout) {
                    let parts: Vec<_> = relative
                        .components()
                        .map(|part| part.as_os_str().to_string_lossy())
                        .collect();
                    files.push(parts.join("/"));
                }
            }
        }
    }
    files.sort();
    let more = files.len().saturating_sub(CARRIED_LIMIT);
    files.truncate(CARRIED_LIMIT);
    (files, more)
}

fn checkout_commit_history(
    worktree: &TaskWorktree,
    head_sha: &str,
) -> Result<(String, String, usize), String> {
    let git = |args: &[&str]| read_worktree_git(worktree, args);
    let base = git(&[
        "log",
        "-1",
        "--no-show-signature",
        "--format=%h %s",
        "--end-of-options",
        &worktree.base_sha,
        "--",
    ])?;
    let range = format!("{}..{head_sha}", worktree.base_sha);
    let commits = git(&[
        "log",
        "--no-show-signature",
        "--format=%h %s",
        &format!("-{COMMIT_LIMIT}"),
        "--end-of-options",
        &range,
        "--",
    ])?;
    let more_commits = if commits.lines().count() == COMMIT_LIMIT {
        git(&["rev-list", "--count", "--end-of-options", &range, "--"])?
            .trim()
            .parse::<usize>()
            .map_err(|error| format!("invalid git rev-list count: {error}"))?
            .saturating_sub(COMMIT_LIMIT)
    } else {
        0
    };
    Ok((base, commits, more_commits))
}

fn render_checkout_state(
    branch: &str,
    base: &str,
    head: &str,
    commits: &str,
    more_commits: usize,
    status: &str,
) -> String {
    let mut block = format!(
        "Your checkout as this message was sent:\nBranch: {branch}\nBase: {base}\nHEAD: {head}\nCommits since base:\n"
    );
    if commits.is_empty() {
        block.push_str("none\n");
    } else {
        block.push_str(commits);
    }
    if more_commits > 0 {
        let _ = writeln!(block, "and {more_commits} more");
    }
    block.push_str("Uncommitted changes (git status --short):\n");
    if status.is_empty() {
        block.push_str("none");
    } else {
        let mut lines = status.lines();
        for line in lines.by_ref().take(STATUS_LIMIT) {
            let _ = writeln!(block, "{line}");
        }
        let more = lines.count();
        if more > 0 {
            let _ = writeln!(block, "and {more} more files");
        }
        block.pop(); // trailing newline
    }
    block
}

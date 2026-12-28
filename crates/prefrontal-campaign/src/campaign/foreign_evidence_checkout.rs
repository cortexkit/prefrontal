use prefrontal_base::worktree::{core_git_command, is_linked_worktree_of, run_core_git_command};
use std::path::{Path, PathBuf};

fn unreadable(path: &Path, reason: &dyn std::fmt::Display) -> String {
    format!(
        "Git couldn't read a repository's checkout at {}: {reason}",
        path.display()
    )
}

fn gone(path: &Path, error: &std::io::Error) -> String {
    format!(
        "the checkout {} is gone or can't be opened ({error}). Each review checks it again, also when it keeps files from an earlier one. Restore it, or include the files from another checkout.",
        path.display()
    )
}

fn git(path: &Path, args: &[&str]) -> Result<String, String> {
    let mut command = core_git_command(path);
    command.args(args);
    let output = run_core_git_command(command).map_err(|error| unreadable(path, &error))?;
    if !output.status.success() {
        return Err(unreadable(
            path,
            &String::from_utf8_lossy(&output.stderr).trim(),
        ));
    }
    String::from_utf8(output.stdout).map_err(|_| "repository root is not UTF-8".into())
}

fn git_path(path: &Path, option: &str) -> Result<PathBuf, String> {
    let output = git(path, &["rev-parse", "--path-format=absolute", option])?;
    let value = output.strip_suffix('\n').unwrap_or(&output);
    let value = Path::new(value);
    if !value.is_absolute() {
        return Err(unreadable(path, &"it named no usable folder"));
    }
    value
        .canonicalize()
        .map_err(|error| unreadable(value, &error))
}

pub(super) fn checkout_root(directory: &Path) -> Result<PathBuf, String> {
    git_path(directory, "--show-toplevel")
}

/// The checkout whose project registration decides whether a review may read
/// `checkout`: for a linked worktree its repository's main checkout, otherwise
/// the checkout itself.
pub(super) fn approval_root(checkout: &Path) -> Result<PathBuf, String> {
    let checkout = checkout
        .canonicalize()
        .map_err(|error| gone(checkout, &error))?;
    let common = git_path(&checkout, "--git-common-dir")?;
    let admin = git_path(&checkout, "--absolute-git-dir")?;
    if common == admin {
        return Ok(checkout);
    }

    // The .git pointer locates the common directory; it doesn't establish membership.
    // Match Git's worktree listing and verify that its metadata points back to this checkout.
    let refuse_registration = || {
        format!(
            "{} isn't a worktree that its repository lists, so that repository's permission doesn't cover it. Compare with `git worktree list` in the main checkout.",
            checkout.display()
        )
    };
    if !is_linked_worktree_of(&common, &checkout) {
        return Err(refuse_registration());
    }
    let mut args = vec!["worktree", "list", "--porcelain"];
    let separator = if prefrontal_process::git_at_least(2, 36) {
        args.push("-z");
        '\0'
    } else {
        '\n'
    };
    let listing = git(&checkout, &args)?;
    let fields = listing.split(separator).collect::<Vec<_>>();
    let mut entries = fields.split(|field| field.is_empty());
    let field_path = |entry: &[&str]| entry.first()?.strip_prefix("worktree ").map(PathBuf::from);
    let primary_entry = entries.next().ok_or_else(&refuse_registration)?;
    let primary = field_path(primary_entry).ok_or_else(&refuse_registration)?;
    if primary_entry.contains(&"bare") {
        return Err(format!(
            "it lies in a worktree of the bare repository {}, which has no main checkout that could be a registered project",
            primary.display()
        ));
    }
    if !entries.any(|entry| {
        field_path(entry)
            .is_some_and(|path| path == prefrontal_process::git_path(&checkout).as_ref())
            && !entry
                .iter()
                .any(|field| *field == "prunable" || field.starts_with("prunable "))
    }) {
        return Err(refuse_registration());
    }
    let primary = primary
        .canonicalize()
        .map_err(|error| gone(&primary, &error))?;
    if primary == checkout
        || checkout_root(&primary)? != primary
        || git_path(&primary, "--absolute-git-dir")? != common
    {
        return Err(refuse_registration());
    }
    if !git(&primary, &["rev-parse", "--show-superproject-working-tree"])?.is_empty() {
        return Err(format!(
            "it lies in a worktree of the Git submodule {}, and a review can't read those",
            primary.display()
        ));
    }
    Ok(primary)
}

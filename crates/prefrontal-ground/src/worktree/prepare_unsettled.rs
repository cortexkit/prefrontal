//! Preparing a launch after the dependency install before it failed. The checkout then holds
//! no packages, or an unverified copy of the main checkout's.
//!
//! The person's own commands run in both cases, but one that fails doesn't stop the launch:
//! an own list often begins with the same install, which fails for the same reason. Detected
//! commands need the packages, so they run only if there is a copy.
use super::{
    override_commands, run_inner_with_commands, LaunchPreparation, INSTALLS, PREFRONTAL_MODULE_ID,
    TIMEOUT,
};
use crate::worktree::{
    node_hydration_failure, node_hydration_failure_notice, node_record, TaskWorktree,
    WorktreesConfig,
};
use std::path::Path;

pub(super) fn run_for_launch(
    wt: &TaskWorktree,
    cfg: &WorktreesConfig,
    path: Option<&str>,
) -> Result<LaunchPreparation, String> {
    let run = || {
        run_inner_with_commands(wt, cfg, path, None, true, TIMEOUT).map(|(fact, build_failure)| {
            LaunchPreparation {
                fact,
                build_failure,
            }
        })
    };
    let Some(failure) = node_hydration_failure(wt) else {
        return run();
    };
    let notice = node_hydration_failure_notice(wt, failure);
    let own = has_own_commands(wt, cfg);
    if node_record::node_install_is_off(failure) || (!own && !node_record::holds_copy(wt)) {
        return Ok(LaunchPreparation {
            fact: notice,
            build_failure: None,
        });
    }
    match run() {
        Ok(preparation) => Ok(LaunchPreparation {
            fact: format!("{notice}\n\n{}", preparation.fact),
            ..preparation
        }),
        // A command that ran and failed is in the result above. This is one that couldn't start.
        Err(error) if own => {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] worktree prepare failed after a failed dependency install; launching with a notice: {error}"
            );
            Ok(LaunchPreparation {
                fact: format!(
                    "{notice}\n\nWorktree prepare failed, and the launch went ahead:\n```text\n{error}\n```"
                ),
                build_failure: None,
            })
        }
        Err(error) => Err(error),
    }
}

fn has_own_commands(wt: &TaskWorktree, cfg: &WorktreesConfig) -> bool {
    match override_commands(Path::new(&wt.repo_root), cfg) {
        Ok(commands) => commands.is_some_and(|commands| !commands.is_empty()),
        Err(error) => {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] worktree prepare: the project's settings can't be read, so only the failed dependency install is reported: {error}"
            );
            false
        }
    }
}

/// Whether a command does nothing but install what the project's lockfile lists, which has
/// just failed. A command that this can't tell for sure runs.
pub(super) fn is_same_install(root: &Path, command: &str) -> bool {
    if command.contains([';', '&', '|', '\n', '`', '$', '<', '>', '(']) {
        return false;
    }
    let Some((_, install, _)) = INSTALLS
        .iter()
        .find(|(locks, _, _)| locks.iter().any(|lock| root.join(lock).is_file()))
    else {
        return false;
    };
    let mut words = command.split_whitespace();
    let tool = words.next().unwrap_or("").trim_matches(['\'', '"']);
    let action = words.next().unwrap_or("");
    install.split_whitespace().next() == tool.rsplit('/').next()
        && (action == "install" || (action, install.starts_with("npm ")) == ("ci", true))
        // A plain word names a package to add; these options install somewhere else.
        && words.all(|word| {
            word.starts_with("--")
                && !["--cwd", "--prefix", "--dir", "--global", "--filter"]
                    .iter()
                    .any(|option| word.starts_with(option))
        })
}

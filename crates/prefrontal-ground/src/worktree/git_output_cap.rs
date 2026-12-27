//! How much of a Git command's output core keeps in memory.

/// Core parses Git's stdout as data; past this size the command fails rather than
/// returning a partial listing.
pub(super) const CORE_GIT_STDOUT_CAP: usize = 64 * 1024 * 1024;

/// What `run_core_git` answers when Git wrote more than that.
pub(super) fn git_output_too_large() -> String {
    format!(
        "git output exceeded {} MiB and the command was stopped",
        CORE_GIT_STDOUT_CAP / (1024 * 1024)
    )
}

#[cfg(test)]
thread_local! {
    pub(super) static TEST_GIT_STDOUT_CAP: std::cell::Cell<Option<usize>> =
        const { std::cell::Cell::new(None) };
}

pub(super) fn core_git_stdout_cap() -> usize {
    #[cfg(test)]
    if let Some(cap) = TEST_GIT_STDOUT_CAP.get() {
        return cap;
    }
    CORE_GIT_STDOUT_CAP
}

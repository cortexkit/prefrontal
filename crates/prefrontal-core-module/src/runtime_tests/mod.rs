//! Tests of lower modules that need the whole runtime (the `runtime()` fixture).
//!
//! The modules these tests exercise no longer depend on `ManagerRuntime`, so they
//! can move into a crate below this one. Their tests that build a full runtime
//! can't move with them, since the runtime stays up here. They live in this tree,
//! grouped by area and named after the module they test, and reach that module
//! through `crate::` paths.
//!
//! Over time each area's tests should go back beside their code, written against
//! that area's own service and test ports instead of the whole runtime.

mod agent_move;
pub(crate) mod consult_worktree;
mod head_switch;
pub(crate) mod lifecycle;
pub(crate) mod others;
pub(crate) mod runner;
mod runner_head_refresh_state;
pub(crate) mod spec_campaign;
mod spent_row_retention;
pub(crate) mod worker_outage_tests;

fn git_before_path_override() -> String {
    #[cfg(windows)]
    {
        prefrontal_process::git_shells()
            .unwrap()
            .sh
            .with_file_name("git.exe")
            .display()
            .to_string()
    }
    #[cfg(unix)]
    {
        let output = std::process::Command::new("sh")
            .args(["-c", "command -v git"])
            .output()
            .unwrap();
        assert!(output.status.success());
        String::from_utf8(output.stdout).unwrap().trim().to_owned()
    }
}

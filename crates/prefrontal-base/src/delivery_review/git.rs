use super::clean_claim_line;
use std::{io::Write, path::Path, process::Stdio};

pub(super) fn git_text(repo: &str, args: &[&str]) -> Result<String, String> {
    git_bytes(repo, args).map(|bytes| String::from_utf8_lossy(&bytes).trim().to_string())
}

pub(super) fn resolve_review_commit(repo: &str, revision: &str) -> Result<String, String> {
    crate::git_input::refuse_option(revision, "ref")?;
    git_text(
        repo,
        &[
            "rev-parse",
            "--verify",
            "--end-of-options",
            &format!("{revision}^{{commit}}"),
        ],
    )
}

/// Git reserves exit 1 for a proven non-ancestor. Execution failures, deadlines,
/// and other exit codes provide no ancestry evidence and must remain unknown.
pub(super) fn git_ancestry(repo: &str, base: &str, candidate: &str) -> Result<bool, String> {
    let mut command = crate::git_policy::operation_command(
        Path::new(repo),
        "git".as_ref(),
        "merge-base".as_ref(),
    )?;
    command
        .args(["merge-base", "--is-ancestor", base, candidate])
        .current_dir(repo);
    let output = crate::command_deadline::run_command_with_wall_clock_deadline(
        command,
        None,
        std::time::Duration::from_secs(1),
        || {},
    )
    .map_err(|error| error.to_string())?;
    match output.status.code() {
        Some(0) => Ok(true),
        Some(1) => Ok(false),
        _ => Err(format!(
            "git ancestry probe {}: {}",
            output.status,
            clean_claim_line(&String::from_utf8_lossy(&output.stderr))
                .chars()
                .take(300)
                .collect::<String>()
        )),
    }
}

pub(super) fn git_bytes(repo: &str, args: &[&str]) -> Result<Vec<u8>, String> {
    git_bytes_with_input(repo, args, &[])
}

pub(super) fn git_bytes_with_input(
    repo: &str,
    args: &[&str],
    input: &[u8],
) -> Result<Vec<u8>, String> {
    let translated = prefrontal_core::stored_path::resolve_stored_path(repo);
    let repo = translated.to_str().ok_or("checkout path is not UTF-8")?;
    let mut command =
        crate::git_policy::operation_command(Path::new(repo), "git".as_ref(), args[0].as_ref())?;
    crate::git_policy::add_internal_args(&mut command, args.iter().map(std::ffi::OsStr::new));
    let output = if input.is_empty() {
        crate::call_keepalive::blocking::output(command).map_err(|error| error.to_string())?
    } else {
        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|error| error.to_string())?;
        let mut stdin = child.stdin.take().ok_or("git stdin unavailable")?;
        // Drain output while sending requests: either pipe can fill on a large delivery.
        std::thread::scope(|scope| {
            let writer = scope.spawn(move || stdin.write_all(input));
            let output = child.wait_with_output().map_err(|error| error.to_string());
            writer
                .join()
                .map_err(|_| "git input writer panicked".to_string())?
                .map_err(|error| error.to_string())?;
            output
        })?
    };
    if output.status.success() {
        Ok(output.stdout)
    } else {
        let detail = String::from_utf8_lossy(&output.stderr);
        Err(detail.trim().chars().take(300).collect())
    }
}

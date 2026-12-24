use prefrontal_process::Command;
use std::io;

pub(crate) fn bash() -> io::Result<Command> {
    #[cfg(unix)]
    return Ok(Command::new("bash"));
    #[cfg(windows)]
    return windows_bash(prefrontal_process::git_shells());
}

pub(crate) fn sh(unix_program: &str) -> io::Result<Command> {
    #[cfg(unix)]
    return Ok(Command::new(unix_program));
    #[cfg(windows)]
    {
        let _ = unix_program;
        windows_sh(prefrontal_process::git_shells())
    }
}

#[cfg(windows)]
pub(crate) fn windows_bash(
    shells: io::Result<impl std::borrow::Borrow<prefrontal_process::GitShells>>,
) -> io::Result<Command> {
    Ok(msys_shell(&shells?.borrow().bash))
}

#[cfg(windows)]
pub(crate) fn windows_sh(
    shells: io::Result<impl std::borrow::Borrow<prefrontal_process::GitShells>>,
) -> io::Result<Command> {
    Ok(msys_shell(&shells?.borrow().sh))
}

#[cfg(windows)]
fn msys_shell(path: &std::path::Path) -> Command {
    let mut msys = std::env::var_os("MSYS").unwrap_or_default();
    if !msys.is_empty() {
        msys.push(" ");
    }
    msys.push("noglob");
    let mut command = Command::new(path);
    command.env("MSYS", msys);
    command
}

pub(crate) fn script<'a>(command: &'a mut Command, flag: &str, script: &str) -> &'a mut Command {
    command.arg(flag);
    #[cfg(unix)]
    command.arg(script);
    #[cfg(windows)]
    command.raw_arg(msys_argument(script));
    command
}

#[cfg(windows)]
fn msys_argument(script: &str) -> String {
    // With MSYS=noglob, the launcher strips matching quote pairs but does not
    // interpret backslashes as escapes. Use adjacent spans and single-quote each
    // literal double quote so the whole script arrives as one unchanged argument.
    format!("\"{}\"", script.replace('"', "\"'\"'\""))
}

#[cfg(any(test, feature = "test-support"))]
pub fn test_sh(program: &str, source: &str) -> Command {
    let mut command = sh(program).expect("locate sh for shell fixture");
    script(&mut command, "-c", source);
    command
}

/// Put a fixture Git shim first on PATH. The shim runs `before_git` and then
/// forwards to the original Git, resolved before the fake can shadow it.
#[cfg(any(test, feature = "test-support"))]
pub fn test_git_path(bin: &std::path::Path, before_git: &str) -> std::ffi::OsString {
    let output = test_sh("sh", "command -v git").output().unwrap();
    assert!(output.status.success(), "{output:?}");
    let git = String::from_utf8(output.stdout).unwrap();
    let git = git.trim().replace('\'', "'\\''");
    let script = format!("#!/bin/sh\n{before_git}\nexec '{git}' \"$@\"\n");
    prefrontal_test_support::write_fake_tool(bin, "git", script).unwrap();
    let old_path = std::env::var_os("PATH").unwrap_or_default();
    std::env::join_paths(std::iter::once(bin.to_owned()).chain(std::env::split_paths(&old_path)))
        .unwrap()
}

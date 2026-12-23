//! Behaviour of the disclaimed builders on macOS: every child owns its TCC
//! responsibility, and pipes, cwd, environment, process group, spawn errors and
//! the std and Tokio Child handles behave as they do for a plain std spawn.
#![cfg(target_os = "macos")]

use prefrontal_process::{AsyncCommand, Command};
use std::{
    io::Write,
    os::unix::process::ExitStatusExt,
    process::{Child, Stdio},
    time::{Duration, Instant},
};

/// The pid macOS holds responsible for `pid`'s TCC requests. A disclaimed
/// child is responsible for itself.
fn responsible(pid: u32) -> u32 {
    type GetResponsible = unsafe extern "C" fn(libc::pid_t) -> libc::pid_t;
    unsafe {
        let symbol = libc::dlsym(
            libc::RTLD_DEFAULT,
            c"responsibility_get_pid_responsible_for_pid".as_ptr(),
        );
        assert!(
            !symbol.is_null(),
            "the responsibility test requires libsystem's query symbol"
        );
        let query = std::mem::transmute::<*mut libc::c_void, GetResponsible>(symbol);
        query(pid as libc::pid_t) as u32
    }
}

fn assert_disclaimed(pid: u32) {
    assert_eq!(
        responsible(pid),
        pid,
        "child {pid} must own its TCC responsibility"
    );
    assert_ne!(pid, std::process::id());
}

/// Spawns a shell that blocks on stdin, so the child is alive while the test
/// inspects it, then feeds it and collects its output.
fn feed(mut child: Child, input: &[u8]) -> std::process::Output {
    child.stdin.take().unwrap().write_all(input).unwrap();
    child.wait_with_output().unwrap()
}

const ECHO_STDIN: &str = "read line; printf 'in=%s cwd=' \"$line\"; pwd -P; printf 'to-stderr' >&2";

#[test]
fn std_child_is_disclaimed_with_pipes_cwd_and_process_group() {
    let child = Command::new("sh")
        .args(["-c", ECHO_STDIN])
        .current_dir("/usr/bin")
        .process_group(0)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let pid = child.id();
    assert_disclaimed(pid);
    assert_eq!(
        unsafe { libc::getpgid(pid as libc::pid_t) },
        pid as libc::pid_t,
        "process_group(0) makes the child its own group leader"
    );
    let output = feed(child, b"payload\n");
    assert!(output.status.success(), "{output:?}");
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        "in=payload cwd=/usr/bin\n"
    );
    assert_eq!(String::from_utf8_lossy(&output.stderr), "to-stderr");
}

#[test]
fn output_and_status_capture_and_report_exit() {
    let output = Command::new("sh")
        .args(["-c", "printf out; printf err >&2; exit 3"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(3));
    assert_eq!(output.stdout, b"out");
    assert_eq!(output.stderr, b"err");
    let status = Command::new("sh")
        .args(["-c", "exit 4"])
        .stdout(Stdio::null())
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(4));
}

#[test]
fn output_applies_std_stdio_defaults_without_changing_the_builder() {
    // std's output(): stdin null, stdout and stderr piped unless set.
    let mut command = Command::new("sh");
    command.args([
        "-c",
        "printf out; printf err >&2; [ \"$(stat -L -f %r /dev/stdin)\" = \"$(stat -f %r /dev/null)\" ]",
    ]);
    let output = command.output().unwrap();
    assert!(
        output.status.success(),
        "stdin must default to null: {output:?}"
    );
    assert_eq!(output.stdout, b"out");
    assert_eq!(output.stderr, b"err");
    // A later spawn() of the same builder inherits stdio again, as in std.
    let child = command.spawn().unwrap();
    assert!(child.stdout.is_none() && child.stderr.is_none() && child.stdin.is_none());
    child.wait_with_output().unwrap();

    // Explicitly set stdio is respected.
    let output = Command::new("sh")
        .args(["-c", "printf out; printf err >&2"])
        .stderr(Stdio::null())
        .output()
        .unwrap();
    assert_eq!(output.stdout, b"out");
    assert!(output.stderr.is_empty());
}

#[test]
fn removed_and_cleared_environment_does_not_reach_the_child() {
    // Ambient secrets and unlisted variables are excluded by the default policy.
    std::env::set_var("PREFRONTAL_TEST_LAUNCH_NONCE", "secret-nonce");
    std::env::set_var("PREFRONTAL_TEST_INHERITED", "kept");
    let output = Command::new("/usr/bin/env")
        .env_remove("PREFRONTAL_TEST_LAUNCH_NONCE")
        .env("PREFRONTAL_TEST_ADDED", "added")
        .output()
        .unwrap();
    let env = String::from_utf8_lossy(&output.stdout);
    assert!(!env.contains("secret-nonce"), "{env}");
    assert!(!env.contains("PREFRONTAL_TEST_INHERITED="), "{env}");
    assert!(env.contains("PREFRONTAL_TEST_ADDED=added\n"), "{env}");

    let output = Command::new("/usr/bin/env")
        .env_clear()
        .env("ONLY", "1")
        .output()
        .unwrap();
    assert_eq!(String::from_utf8_lossy(&output.stdout), "ONLY=1\n");
}

#[test]
fn set_id_programs_spawn_although_macos_will_not_describe_them() {
    // /bin/ps is setuid root: the responsibility query answers -1 for it.
    let output = Command::new("/bin/ps")
        .args(["-o", "pid=", "-p", &std::process::id().to_string()])
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    assert_eq!(
        String::from_utf8_lossy(&output.stdout).trim(),
        std::process::id().to_string()
    );
}

#[test]
fn std_child_try_wait_kill_and_wait() {
    let mut child = Command::new("/bin/sleep").arg("60").spawn().unwrap();
    assert_disclaimed(child.id());
    assert!(child.try_wait().unwrap().is_none());
    child.kill().unwrap();
    let status = child.wait().unwrap();
    assert_eq!(status.signal(), Some(libc::SIGKILL));
    assert_eq!(child.try_wait().unwrap(), Some(status));
}

#[test]
fn spawn_error_carries_the_os_error_on_every_route() {
    // Both an absolute spawn and a bare-name lookup (including an overridden
    // PATH) report the same error kind and errno callers match on.
    let missing = [
        Command::new("/definitely/missing/prefrontal-executable")
            .spawn()
            .unwrap_err(),
        Command::new("prefrontal-missing-program-on-path")
            .output()
            .unwrap_err(),
        Command::new("prefrontal-missing-program-on-path")
            .env("PATH", "/bin:/usr/bin")
            .status()
            .unwrap_err(),
    ];
    for error in missing {
        assert_eq!(error.kind(), std::io::ErrorKind::NotFound, "{error:?}");
        assert_eq!(error.raw_os_error(), Some(libc::ENOENT), "{error:?}");
    }
}

#[tokio::test]
async fn tokio_child_is_disclaimed_waits_and_is_killed_on_drop() {
    let output = AsyncCommand::new("sh")
        .args(["-c", "printf async; printf err >&2; exit 5"])
        .output()
        .await
        .unwrap();
    assert_eq!(output.status.code(), Some(5));
    assert_eq!(output.stdout, b"async");
    assert_eq!(output.stderr, b"err");

    let mut child = AsyncCommand::new("/bin/sleep")
        .arg("60")
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let pid = child.id().unwrap();
    assert_disclaimed(pid);
    assert!(child.try_wait().unwrap().is_none());
    drop(child);
    let deadline = Instant::now() + Duration::from_secs(5);
    while unsafe { libc::kill(pid as libc::pid_t, 0) } == 0 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_ne!(
        unsafe { libc::kill(pid as libc::pid_t, 0) },
        0,
        "kill-on-drop must kill and reap the child"
    );

    let mut child = AsyncCommand::new("/bin/sleep").arg("60").spawn().unwrap();
    child.start_kill().unwrap();
    let status = child.wait().await.unwrap();
    assert_eq!(status.signal(), Some(libc::SIGKILL));
}

#[test]
fn a_bare_program_with_an_overridden_path_and_cwd_is_disclaimed() {
    let child = Command::new("sh")
        .args(["-c", ECHO_STDIN])
        .env_clear()
        .env("PATH", "/bin:/usr/bin")
        .current_dir("/usr/bin")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    assert_disclaimed(child.id());
    let output = feed(child, b"payload\n");
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        "in=payload cwd=/usr/bin\n"
    );
}

#[test]
fn forking_routes_still_disclaim() {
    // setsid() forks, starts a new session, and disclaims the child before
    // replacing its process image with the original bare program.
    let child = Command::new("sh")
        .args(["-c", ECHO_STDIN])
        .setsid()
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let pid = child.id();
    assert_disclaimed(pid);
    assert_eq!(
        unsafe { libc::getsid(pid as libc::pid_t) },
        pid as libc::pid_t,
        "setsid() makes the child lead a new session"
    );
    let output = feed(child, b"session\n");
    assert!(String::from_utf8_lossy(&output.stdout).starts_with("in=session"));
}

#[test]
fn reused_setexec_builder_uses_the_latest_environment() {
    let mut command = Command::new("sh");
    command
        .setsid()
        .args(["-c", "printf '%s' \"$VALUE\""])
        .env("VALUE", "first");
    let first = command.output().unwrap();
    assert_eq!(first.stdout, b"first");
    // Changing PATH must replace the cached execution image, even when the
    // same bare-program builder has already taken the SETEXEC route.
    command.env("PATH", "/bin:/usr/bin").env("VALUE", "second");
    let second = command.output().unwrap();
    assert_eq!(second.stdout, b"second");
    command.env_remove("PATH").env("VALUE", "third");
    let third = command.output().unwrap();
    assert_eq!(third.stdout, b"third");
}

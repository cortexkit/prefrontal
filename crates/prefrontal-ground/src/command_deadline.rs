//! Run a child process to completion or stop its whole tree at a
//! wall-clock deadline.
//!
//! Git and other helpers that core runs synchronously must not hang a worker
//! thread forever. The tree lets the deadline stop descendants too.

use prefrontal_process::{Command, StopPolicy};
use std::io::{self, Read, Write};
use std::process::{Output, Stdio};
use std::thread;
use std::time::{Duration, Instant};

/// Runs `command`, feeding it `stdin` when given, and collects its output.
/// When `timeout` passes first, `on_timeout` runs once, the process tree stops
/// after its grace period, and the call fails with `ErrorKind::TimedOut`.
pub fn run_command_with_wall_clock_deadline<F>(
    mut command: Command,
    stdin: Option<&[u8]>,
    timeout: Duration,
    on_timeout: F,
) -> io::Result<Output>
where
    F: FnOnce(),
{
    command
        .stdin(if stdin.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    // The private process group is enough to stop descendants. A new session
    // would force std to fork on macOS.
    let mut child = command.spawn_tree()?;
    let stdin_writer = match (stdin, child.stdin().take()) {
        (Some(bytes), Some(mut child_stdin)) => {
            let bytes = bytes.to_vec();
            Some(thread::spawn(move || child_stdin.write_all(&bytes)))
        }
        _ => None,
    };
    let stdout = child.stdout().take();
    let stderr = child.stderr().take();
    let stdout_reader = thread::spawn(move || {
        let mut bytes = Vec::new();
        if let Some(mut stdout) = stdout {
            stdout.read_to_end(&mut bytes)?;
        }
        Ok::<_, io::Error>(bytes)
    });
    let stderr_reader = thread::spawn(move || {
        let mut bytes = Vec::new();
        if let Some(mut stderr) = stderr {
            stderr.read_to_end(&mut bytes)?;
        }
        Ok::<_, io::Error>(bytes)
    });
    let deadline = Instant::now() + timeout;
    let mut on_timeout = Some(on_timeout);
    let status = loop {
        if let Some(status) = child.try_wait()? {
            break status;
        }
        if Instant::now() >= deadline {
            if let Some(on_timeout) = on_timeout.take() {
                on_timeout();
            }
            let _ = child.stop(StopPolicy::COMMAND_DEADLINE);
            if let Some(writer) = stdin_writer {
                let _ = writer.join();
            }
            let _ = stdout_reader.join();
            let _ = stderr_reader.join();
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!(
                    "process exceeded its {}ms wall-clock deadline",
                    timeout.as_millis()
                ),
            ));
        }
        thread::sleep(Duration::from_millis(10));
    };
    let panicked = |stream: &str| io::Error::other(format!("process {stream} thread panicked"));
    if let Some(writer) = stdin_writer {
        writer.join().map_err(|_| panicked("stdin writer"))??;
    }
    let stdout = stdout_reader
        .join()
        .map_err(|_| panicked("stdout reader"))??;
    let stderr = stderr_reader
        .join()
        .map_err(|_| panicked("stderr reader"))??;
    Ok(Output {
        status,
        stdout,
        stderr,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn shell(script: &str) -> Command {
        crate::shell_command::test_sh("sh", script)
    }

    #[test]
    fn completes_with_output_and_feeds_stdin() {
        let output = run_command_with_wall_clock_deadline(
            shell("exec cat -"),
            Some(b"hello"),
            Duration::from_secs(10),
            || panic!("cat must finish before the deadline"),
        )
        .unwrap();
        assert!(output.status.success());
        assert_eq!(output.stdout, b"hello");
    }

    #[cfg(unix)]
    #[test]
    fn deadline_uses_a_private_group_without_a_new_session() {
        const SESSION: &str = "PREFRONTAL_TEST_DEADLINE_SESSION";
        if let Some(session) = std::env::var_os(SESSION) {
            let session: libc::pid_t = session.to_str().unwrap().parse().unwrap();
            assert_eq!(
                unsafe { libc::getpgrp() },
                std::process::id() as libc::pid_t
            );
            assert_eq!(unsafe { libc::getsid(0) }, session);
            return;
        }
        let session = unsafe { libc::getsid(0) };
        // A Linux PID namespace can report zero for a session outside it.
        assert!(session >= 0);
        let mut command = Command::new(prefrontal_test_support::current_test_exe().unwrap());
        command
            .args([
                "--exact",
                "command_deadline::tests::deadline_uses_a_private_group_without_a_new_session",
            ])
            .env(SESSION, session.to_string());
        let output =
            run_command_with_wall_clock_deadline(command, None, Duration::from_secs(5), || {})
                .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed;"),
            "{stdout}"
        );
    }

    #[test]
    fn kills_the_process_at_the_deadline() {
        let mut timed_out = false;
        let started = Instant::now();
        let error = run_command_with_wall_clock_deadline(
            shell("exec sleep 30"),
            None,
            Duration::from_millis(100),
            || timed_out = true,
        )
        .unwrap_err();
        assert!(timed_out);
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        assert!(started.elapsed() < Duration::from_secs(10));
    }
}

#![cfg(any(unix, windows))]

use prefrontal_process::{process_is_alive, Command, StopPolicy};
use std::{
    io::{BufRead, BufReader, Read},
    process::Stdio,
    sync::mpsc::{self, Receiver},
    thread,
    time::{Duration, Instant},
};

const ROLE: &str = "PREFRONTAL_PROCESS_TREE_FIXTURE";
const LIMIT: Duration = Duration::from_secs(10);
const POLL: Duration = Duration::from_millis(5);

fn fixture(role: &str) -> Command {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args([
            "--exact",
            "child_tree::fixture_main",
            "--ignored",
            "--nocapture",
        ])
        .env(ROLE, role);
    command
}

#[test]
#[ignore = "the tree tests launch this entry point as a child"]
fn fixture_main() {
    match std::env::var(ROLE).as_deref() {
        Ok(role @ ("root" | "early-root")) => {
            // Create the descendant before reporting that the root is ready.
            // Deliberately do not wait: the supervisor must kill this child.
            drop(fixture("grandchild").spawn().unwrap());
            if role == "early-root" {
                return;
            }
            thread::sleep(LIMIT * 2);
        }
        Ok("grandchild") => {
            #[cfg(unix)]
            // SAFETY: the child sets its own SIGTERM disposition to ignore.
            unsafe {
                libc::signal(libc::SIGTERM, libc::SIG_IGN)
            };
            println!("member={}", std::process::id());
            thread::sleep(LIMIT * 2);
        }
        #[cfg(windows)]
        Ok("nested-root") => run_sync_tree(false),
        #[cfg(windows)]
        Ok("nested-early-root") => run_sync_tree(true),
        #[cfg(windows)]
        Ok("nested-async") => windows::run_async_tree(),
        #[cfg(windows)]
        Ok("echo") => {
            std::io::copy(&mut std::io::stdin(), &mut std::io::stdout()).unwrap();
            std::process::exit(0);
        }
        #[cfg(windows)]
        Ok("stderr") => windows::write_fixture_stderr(),
        _ => panic!("missing fixture role"),
    }
}

fn split_handshake(pipe: impl Read + Send + 'static) -> (Receiver<u32>, Receiver<()>) {
    let (pid_tx, pid_rx) = mpsc::channel();
    let (eof_tx, eof_rx) = mpsc::channel();
    thread::spawn(move || {
        for line in BufReader::new(pipe).lines() {
            let line = line.unwrap();
            if let Some((_, pid)) = line.split_once("member=") {
                pid_tx.send(pid.parse().unwrap()).unwrap();
            }
        }
        let _ = eof_tx.send(());
    });
    (pid_rx, eof_rx)
}

fn poll_until<T>(mut poll: impl FnMut() -> Option<T>) -> Option<T> {
    let started = Instant::now();
    loop {
        if let Some(value) = poll() {
            return Some(value);
        }
        if started.elapsed() >= LIMIT {
            return None;
        }
        thread::sleep(POLL);
    }
}

fn run_sync_tree(early_root: bool) {
    let mut tree = fixture(if early_root { "early-root" } else { "root" })
        .stdout(Stdio::piped())
        .spawn_tree()
        .unwrap();
    #[cfg(unix)]
    let root_pid = tree.id();
    let (member, eof) = split_handshake(tree.stdout().take().unwrap());
    let member = member.recv_timeout(LIMIT);
    if early_root {
        poll_until(|| tree.try_wait().unwrap()).expect("early root exited");
    }
    #[cfg(windows)]
    let member_handle = member.as_ref().ok().map(|pid| windows::member_handle(*pid));
    let status = tree.stop(StopPolicy::HARNESS).unwrap();
    #[cfg(windows)]
    windows::assert_has_exited(&member_handle.unwrap());
    assert!(member.unwrap() > 0);
    // The grandchild deliberately keeps stdout open; EOF verifies it cannot
    // still be running, even on Unix systems where its zombie outlives it.
    eof.recv_timeout(LIMIT)
        .expect("grandchild's stdout closed after stop");
    #[cfg(unix)]
    {
        assert!(!process_is_alive(root_pid));
        assert_eq!(
            std::os::unix::process::ExitStatusExt::signal(&status.unwrap()),
            Some(libc::SIGTERM)
        );
    }
    #[cfg(windows)]
    assert_eq!(status.map(|status| status.success()), Some(early_root));
}

// This pins the Unix group's TERM result and verifies escalation still
// reaches the grandchild after the leader reacts to TERM.
#[cfg(unix)]
#[test]
fn unix_tree_stops_term_resistant_grandchild() {
    run_sync_tree(false);
}

#[cfg(windows)]
fn run_inside_parent_job(role: &str) {
    let mut parent = fixture(role).spawn_tree().unwrap();
    let status = match poll_until(|| parent.try_wait().unwrap()) {
        Some(status) => status,
        None => {
            let _ = parent.stop(StopPolicy::BOUNDED_PROCESS);
            panic!("nested tree fixture exceeded its deadline");
        }
    };
    // The nested assertions have completed while the outer kill-on-close
    // job is still open; it must not account for the grandchild's exit.
    assert!(status.success(), "nested fixture returned {status}");
}

#[cfg(windows)]
#[test]
fn windows_nested_job_stops_grandchild() {
    run_inside_parent_job("nested-root");
}

#[cfg(windows)]
#[test]
fn windows_nested_job_stops_grandchild_after_root_exits() {
    run_inside_parent_job("nested-early-root");
}

#[cfg(windows)]
#[test]
fn windows_async_nested_job_stops_grandchild_after_root_exits() {
    run_inside_parent_job("nested-async");
}

#[cfg(windows)]
#[path = "child_tree/windows.rs"]
mod windows;

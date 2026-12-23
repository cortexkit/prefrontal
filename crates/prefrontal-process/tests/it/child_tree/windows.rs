use super::*;
use prefrontal_process::{
    filetime_to_unix_millis, windows_boot_time, windows_process_start_time, AsyncCommand, ChildTree,
};
use std::{
    io::{self, Write},
    os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle},
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::io::AsyncBufReadExt;
use windows_sys::Win32::{
    Foundation::WAIT_OBJECT_0,
    System::Threading::{OpenProcess, WaitForSingleObject, PROCESS_SYNCHRONIZE},
};

#[path = "windows/pipe_threads.rs"]
mod pipe_threads;
use pipe_threads::{PipeReader, PipeWriter};

pub(super) fn member_handle(pid: u32) -> OwnedHandle {
    // SAFETY: a successful OpenProcess returns a newly owned handle.
    let handle = unsafe { OpenProcess(PROCESS_SYNCHRONIZE, 0, pid) };
    assert!(
        !handle.is_null(),
        "could not open job member {pid}: {}",
        io::Error::last_os_error()
    );
    unsafe { OwnedHandle::from_raw_handle(handle) }
}

pub(super) fn assert_has_exited(handle: &OwnedHandle) {
    // SAFETY: the handle remains open and grants PROCESS_SYNCHRONIZE.
    assert_eq!(
        unsafe { WaitForSingleObject(handle.as_raw_handle(), 0) },
        WAIT_OBJECT_0
    );
}

pub(super) fn run_async_tree() {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let mut tree = AsyncCommand::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "child_tree::fixture_main",
                    "--ignored",
                    "--nocapture",
                ])
                .env(ROLE, "early-root")
                .stdout(Stdio::piped())
                .spawn_tree()
                .unwrap();
            let mut output = tokio::io::BufReader::new(tree.stdout().take().unwrap()).lines();
            let pid = tokio::time::timeout(LIMIT, async {
                while let Some(line) = output.next_line().await.unwrap() {
                    if let Some((_, pid)) = line.split_once("member=") {
                        return pid.parse().unwrap();
                    }
                }
                panic!("missing async grandchild handshake");
            })
            .await
            .unwrap();
            let grandchild = member_handle(pid);
            assert!(tokio::time::timeout(LIMIT, tree.wait())
                .await
                .unwrap()
                .unwrap()
                .success());
            tree.stop(StopPolicy::HARNESS).unwrap();
            assert_has_exited(&grandchild);
        });
}

#[test]
fn windows_pid_liveness_and_start_time() {
    let tree = fixture("grandchild")
        .stdout(Stdio::null())
        .spawn_tree()
        .unwrap();
    let pid = tree.id();
    assert!(
        windows_process_start_time(pid).unwrap()
            >= windows_process_start_time(std::process::id()).unwrap(),
        "a child can't be older than the process that spawned it"
    );
    assert!(process_is_alive(pid));
    assert!(
        !process_is_alive(u32::MAX),
        "invalid pid was never allocated"
    );
    tree.stop(StopPolicy::BOUNDED_PROCESS).unwrap();
    assert!(poll_until(|| (!process_is_alive(pid)).then_some(())).is_some());
}

#[test]
fn windows_boot_filetime_is_stable_and_precedes_our_start() {
    let boot = windows_boot_time().unwrap();
    assert_eq!(boot, windows_boot_time().unwrap());
    let boot_ms = filetime_to_unix_millis(boot).unwrap();
    let start_ms =
        filetime_to_unix_millis(windows_process_start_time(std::process::id()).unwrap()).unwrap();
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis();
    assert!(boot_ms > 0 && boot_ms <= start_ms && u128::from(start_ms) <= now);
}

#[test]
fn windows_dropping_tree_closes_its_job() {
    let tree = fixture("grandchild")
        .stdout(Stdio::null())
        .spawn_tree()
        .unwrap();
    let handle = member_handle(tree.id());
    drop(tree);
    // SAFETY: the handle remains valid and LIMIT is a finite Win32 timeout.
    assert_eq!(
        unsafe { WaitForSingleObject(handle.as_raw_handle(), LIMIT.as_millis() as u32) },
        WAIT_OBJECT_0
    );
}

const PIPE_BYTES: usize = 192 * 1024;

fn pipe_payload() -> Vec<u8> {
    (0..PIPE_BYTES).map(|index| (index % 251) as u8).collect()
}

pub(super) fn write_fixture_stderr() {
    std::io::stderr().write_all(&pipe_payload()).unwrap();
}

fn poll_io<T>(tree: ChildTree<std::process::Child>, mut poll: impl FnMut() -> Option<T>) -> T {
    let Some(result) = poll_until(&mut poll) else {
        let _ = tree.stop(StopPolicy::BOUNDED_PROCESS);
        panic!("pipe supervisor reached its deadline");
    };
    assert!(tree.stop(StopPolicy::HARNESS).unwrap().unwrap().success());
    result
}

#[test]
fn windows_pipe_threads_echo_more_than_one_pipe_buffer() {
    let mut tree = fixture("echo")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn_tree()
        .unwrap();
    let input = pipe_payload();
    let writer = PipeWriter::spawn(tree.stdin().take().unwrap(), &input).unwrap();
    let mut reader = PipeReader::spawn(tree.stdout().take().unwrap()).unwrap();
    let mut written = false;
    let mut output = Vec::new();
    poll_io(tree, || {
        reader
            .drain(|chunk| {
                output.extend_from_slice(chunk);
                Ok(())
            })
            .unwrap();
        written = written || writer.try_finish().unwrap();
        (written && reader.is_done()).then_some(())
    });
    // The test harness prints its banner before entering the echo fixture.
    assert!(output.ends_with(&input));
}

#[test]
fn windows_pipe_reader_drains_bytes_after_the_retention_cap() {
    let mut tree = fixture("stderr")
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn_tree()
        .unwrap();
    let mut reader = PipeReader::spawn(tree.stderr().take().unwrap()).unwrap();
    let mut prefix = Vec::new();
    let mut drained = 0;
    const CAP: usize = 73;
    poll_io(tree, || {
        reader
            .drain(|chunk| {
                drained += chunk.len();
                prefix.extend_from_slice(&chunk[..chunk.len().min(CAP - prefix.len())]);
                Ok(())
            })
            .unwrap();
        reader.is_done().then_some(())
    });
    assert_eq!(drained, PIPE_BYTES);
    assert_eq!(prefix, &pipe_payload()[..CAP]);
}

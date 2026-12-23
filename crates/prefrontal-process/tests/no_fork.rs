//! Mechanism check: on macOS prefrontal_process's Command and AsyncCommand
//! (which disclaim this process's TCC responsibility for their children)
//! create children without fork() of this process. fork() of a large daemon walks and copies its whole
//! address space and holds malloc's locks against every other thread, which is
//! the cost this route exists to avoid.
//!
//! The fork count comes from a pthread_atfork handler, which libSystem runs on
//! every fork() in the process. This file holds a single test so that no other
//! test in the same process forks concurrently.
#![cfg(target_os = "macos")]

use prefrontal_process::{AsyncCommand, Command};
use prefrontal_test_support::ScratchDir;
use std::{
    fs,
    hint::black_box,
    os::unix::fs::symlink,
    process::Stdio,
    sync::atomic::{AtomicUsize, Ordering},
    sync::Arc,
};

static FORKS: AtomicUsize = AtomicUsize::new(0);

extern "C" fn count_fork() {
    FORKS.fetch_add(1, Ordering::SeqCst);
}

fn responsible(pid: u32) -> u32 {
    type GetResponsible = unsafe extern "C" fn(libc::pid_t) -> libc::pid_t;
    unsafe {
        let symbol = libc::dlsym(
            libc::RTLD_DEFAULT,
            c"responsibility_get_pid_responsible_for_pid".as_ptr(),
        );
        assert!(
            !symbol.is_null(),
            "libsystem's responsibility query is missing"
        );
        let query = std::mem::transmute::<*mut libc::c_void, GetResponsible>(symbol);
        query(pid as libc::pid_t) as u32
    }
}

fn assert_bare_program_resolution() {
    let root = ScratchDir::new("spawn-child-path");
    let first = root.join("first");
    let second = root.join("second");
    fs::create_dir(&first).unwrap();
    fs::create_dir(&second).unwrap();
    symlink("/bin/echo", first.join("emit")).unwrap();
    symlink("/usr/bin/printf", second.join("emit")).unwrap();

    let mut command = Command::new("emit");
    assert_eq!(command.get_program(), "emit");
    command.arg("picked").env_clear().env("PATH", &first);
    assert_eq!(command.output().unwrap().stdout, b"picked\n");
    command.env("PATH", &second);
    assert_eq!(command.output().unwrap().stdout, b"picked");

    let error = command.env_remove("PATH").output().unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
    assert_eq!(error.raw_os_error(), Some(libc::ENOENT));

    command.current_dir(root.path()).env("PATH", "first");
    assert_eq!(command.output().unwrap().stdout, b"picked\n");

    let shell = Command::new("sh")
        .env_clear()
        .args(["-c", "printf '%s' \"$0\""])
        .output()
        .unwrap();
    assert!(shell.status.success());
    assert_eq!(shell.stdout, b"sh", "the bare name is still argv[0]");
}

async fn assert_parallel_bare_spawns() {
    let start = Arc::new(tokio::sync::Barrier::new(8));
    let mut workers = Vec::new();
    for i in 0..8 {
        let start = start.clone();
        workers.push(tokio::spawn(async move {
            let (program, expected): (_, &[u8]) = if i % 2 == 0 {
                ("echo", b"message\n")
            } else {
                ("printf", b"message")
            };
            start.wait().await;
            for _ in 0..4 {
                let output = Command::new(program).arg("message").output().unwrap();
                assert!(output.status.success());
                assert_eq!(output.stdout, expected, "sync {program}");
                let output = AsyncCommand::new(program)
                    .arg("message")
                    .output()
                    .await
                    .unwrap();
                assert!(output.status.success());
                assert_eq!(output.stdout, expected, "async {program}");
            }
        }));
    }
    for worker in workers {
        worker.await.unwrap();
    }
}

#[test]
fn spawning_from_a_large_heap_never_forks() {
    assert_eq!(
        unsafe { libc::pthread_atfork(Some(count_fork), None, None) },
        0
    );

    // Reading the cached route status runs nothing: before any spawn the
    // binding canary has not run, and asking again still finds it unrun.
    assert_eq!(prefrontal_process::native_route_status(), None);
    assert_eq!(prefrontal_process::native_route_status(), None);

    // A resident heap of many medium allocations, like a long-running daemon.
    const CHUNK: usize = 64 * 1024;
    let heap: Vec<Vec<u8>> = (0..(256 * 1024 * 1024 / CHUNK))
        .map(|index| vec![(index % 251) as u8 + 1; CHUNK])
        .collect();
    black_box(&heap);

    let mut child = Command::new("sleep").arg("60").spawn().unwrap();
    assert_eq!(responsible(child.id()), child.id());
    child.kill().unwrap();
    child.wait().unwrap();
    assert_eq!(FORKS.load(Ordering::SeqCst), 0, "bare sleep forked");
    assert_bare_program_resolution();

    // Absolute programs (including Git pinned by the builder) keep the fast
    // path even with the cleared environment, cwd and process group.
    assert!(Command::new("git")
        .arg("--version")
        .output()
        .unwrap()
        .status
        .success());
    let output = Command::new("/bin/sh")
        .args(["-c", "printf ok"])
        .output()
        .unwrap();
    assert_eq!(output.stdout, b"ok");

    let mut child = Command::new("/bin/sleep")
        .arg("60")
        .current_dir("/usr")
        .stdin(Stdio::null())
        .spawn_tree()
        .unwrap();
    assert_eq!(
        unsafe { libc::getpgid(child.id() as i32) },
        child.id() as i32
    );
    assert_eq!(
        responsible(child.id()),
        child.id(),
        "std child is disclaimed"
    );
    child.request_term().unwrap();
    child.wait().unwrap();

    let output = Command::new("/usr/bin/env")
        .env_clear()
        .env("ONLY", "1")
        .output()
        .unwrap();
    assert_eq!(output.stdout, b"ONLY=1\n");

    let status = Command::new("/bin/sh")
        .args(["-c", "exit 0"])
        .env_remove("HOME")
        .current_dir("/")
        .status()
        .unwrap();
    assert!(status.success());

    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let child = AsyncCommand::new("/bin/sleep")
                .arg("60")
                .kill_on_drop(true)
                .spawn()
                .unwrap();
            let pid = child.id().unwrap();
            assert_eq!(responsible(pid), pid, "tokio child is disclaimed");
            drop(child);
            let output = AsyncCommand::new("/bin/sh")
                .args(["-c", "printf async"])
                .output()
                .await
                .unwrap();
            assert_eq!(output.stdout, b"async");
            assert_parallel_bare_spawns().await;
        });

    assert_eq!(
        FORKS.load(Ordering::SeqCst),
        0,
        "a disclaimed spawn forked this process"
    );
    assert_eq!(prefrontal_process::native_route_status(), Some(true));

    // Control: the counter does see std's fork path. setsid() takes the
    // forking SETEXEC route.
    assert!(Command::new("/usr/bin/true")
        .setsid()
        .status()
        .unwrap()
        .success());
    assert!(
        FORKS.load(Ordering::SeqCst) >= 1,
        "the fork counter missed a fork"
    );
}

#![cfg(target_os = "macos")]

use prefrontal_process::Command;
use std::{
    io::{Read, Write},
    process::Stdio,
};

extern "C" {
    #[allow(dead_code)]
    fn responsibility_get_pid_responsible_for_pid(pid: libc::pid_t) -> libc::pid_t;
}

fn responsible(pid: libc::pid_t) -> libc::pid_t {
    type GetResponsible = unsafe extern "C" fn(libc::pid_t) -> libc::pid_t;
    unsafe {
        let symbol = libc::dlsym(
            libc::RTLD_DEFAULT,
            c"responsibility_get_pid_responsible_for_pid".as_ptr(),
        );
        assert!(
            !symbol.is_null(),
            "the responsibility integration test requires libsystem's query symbol"
        );
        let query = std::mem::transmute::<*mut libc::c_void, GetResponsible>(symbol);
        query(pid)
    }
}

#[test]
fn responsibility_child_probe() {
    if std::env::var_os("PREFRONTAL_RESPONSIBILITY_CHILD").is_none() {
        return;
    }
    let pid = std::process::id() as libc::pid_t;
    let owner = responsible(pid);
    println!("responsibility child={pid} responsible={owner}");
    assert_eq!(owner, pid, "the child must own its TCC responsibility");
    assert_ne!(
        owner,
        unsafe { libc::getppid() },
        "the daemon must not be responsible for the child"
    );
    assert_eq!(std::env::var_os("PREFRONTAL_REMOVED_ENV"), None);
    assert_eq!(
        unsafe { libc::getpgrp() },
        pid,
        "process_group(0) survives SETEXEC"
    );
    assert_eq!(
        std::env::current_dir().unwrap(),
        std::path::PathBuf::from(std::env::var_os("PREFRONTAL_EXPECTED_CWD").unwrap())
    );
    let mut input = String::new();
    std::io::stdin().read_to_string(&mut input).unwrap();
    assert_eq!(input, "pipe payload");
    eprintln!("stderr pipe survived");
}

#[test]
fn disclaimed_child_reports_its_own_responsible_pid() {
    let dir = prefrontal_test_support::scratch_root();
    std::fs::create_dir_all(&dir).unwrap();
    let dir = std::fs::canonicalize(dir).unwrap();
    let executable = prefrontal_test_support::current_test_exe().unwrap();
    let mut child = Command::new(executable)
        .args([
            "--exact",
            "disclaimed_responsibility::responsibility_child_probe",
            "--nocapture",
        ])
        .env("PREFRONTAL_RESPONSIBILITY_CHILD", "1")
        .env("PREFRONTAL_EXPECTED_CWD", &dir)
        .env("PREFRONTAL_REMOVED_ENV", "secret")
        .env_remove("PREFRONTAL_REMOVED_ENV")
        .current_dir(&dir)
        .process_group(0)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let pid = child.id();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(b"pipe payload")
        .unwrap();
    let output = child.wait_with_output().unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "stdout={stdout}\nstderr={stderr}");
    assert!(
        stdout.contains(&format!("responsibility child={pid} responsible={pid}")),
        "{stdout}"
    );
    assert!(stderr.contains("stderr pipe survived"), "{stderr}");
}

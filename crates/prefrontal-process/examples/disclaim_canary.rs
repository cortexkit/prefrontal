//! Reports, from a binary built like a shipped one, whether
//! prefrontal_process's builders (which make each child responsible for its
//! own macOS TCC permission requests) create children with posix_spawn here.
//! It prints the binding canary result (whether std's posix_spawnp call
//! reaches the crate's override in this binary), a child's TCC responsibility
//! and the total and per-spawn fork counts.
//!
//! Usage: `cargo run --release -p prefrontal-process --example disclaim_canary`.
//! Exits non-zero when the native route is not verified, the child is not
//! responsible for itself, or a spawn forked.

#[cfg(target_os = "macos")]
fn main() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    static FORKS: AtomicUsize = AtomicUsize::new(0);
    extern "C" fn count_fork() {
        FORKS.fetch_add(1, Ordering::SeqCst);
    }
    assert_eq!(
        unsafe { libc::pthread_atfork(Some(count_fork), None, None) },
        0
    );

    let verified = prefrontal_process::native_route_verified();
    let before_sleep = FORKS.load(Ordering::SeqCst);
    let mut child = prefrontal_process::Command::new("sleep")
        .arg("5")
        .spawn()
        .expect("spawn sleep");
    let sleep_forks = FORKS.load(Ordering::SeqCst) - before_sleep;
    let pid = child.id() as libc::pid_t;
    type GetResponsible = unsafe extern "C" fn(libc::pid_t) -> libc::pid_t;
    let responsible = unsafe {
        let symbol = libc::dlsym(
            libc::RTLD_DEFAULT,
            c"responsibility_get_pid_responsible_for_pid".as_ptr(),
        );
        assert!(!symbol.is_null());
        std::mem::transmute::<*mut libc::c_void, GetResponsible>(symbol)(pid)
    };
    child.kill().unwrap();
    child.wait().unwrap();
    let before_git = FORKS.load(Ordering::SeqCst);
    let output = prefrontal_process::Command::new("git")
        .arg("--version")
        .output()
        .expect("run git");
    let forks = FORKS.load(Ordering::SeqCst);
    let git_forks = forks - before_git;

    println!(
        "native_route_verified={verified} child={pid} responsible={responsible} forks={forks} \
         git_output_ok={} sleep_forks={sleep_forks} git_forks={git_forks}",
        output.status.success()
    );
    if !verified || responsible != pid || forks != 0 || !output.status.success() {
        std::process::exit(1);
    }
}

#[cfg(not(target_os = "macos"))]
fn main() {
    println!("the disclaim canary only applies to macOS");
}

use prefrontal_process::{ChildTree, Command};
use std::io::Read;
use std::process::{Child, Stdio};

const CHILD_ROLE: &str = "PREFRONTAL_TEST_TEARDOWN_OWNER_CHILD";

#[test]
fn teardown_owner_fixture() {
    if std::env::var_os(CHILD_ROLE).is_some() {
        std::io::stdin().read_to_end(&mut Vec::new()).unwrap();
    }
}

pub(super) fn live_other_process() -> ChildTree<Child> {
    Command::new(prefrontal_test_support::current_test_exe().unwrap())
        .args([
            "--exact",
            "worktree::supervision_tests::teardown_owner_fixture",
        ])
        .env(CHILD_ROLE, "1")
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn_tree()
        .unwrap()
}

pub(super) fn stop(mut child: ChildTree<Child>) {
    // Waiting closes the stdin pipe; the fixture exits upon reading EOF.
    assert!(child.wait().unwrap().success());
}

pub(super) fn dead_pid() -> u32 {
    if cfg!(windows) {
        // Windows can give a freed number to the next program at once. It never gets here.
        return u32::MAX - 3;
    }
    let child = live_other_process();
    let pid = child.id();
    stop(child);
    pid
}

#[test]
fn core_git_stops_and_reaps_a_hung_command_at_its_deadline() {
    use std::time::{Duration, Instant};

    let repo = prefrontal_test_support::ScratchDir::new("core-git-deadline");
    assert!(Command::git()
        .current_dir(repo.path())
        .args(["init", "-q"])
        .status()
        .unwrap()
        .success());
    #[cfg(unix)]
    let hang = format!(
        r#"alias.hang=!set -- $(ps -o ppid=,pgid= -p "$PPID"); [ "$1" = {} ] && [ "$2" = "$PPID" ] && printf '%s\n' "$PPID" > git-root.pid; exec sleep 30"#,
        std::process::id()
    );
    #[cfg(windows)]
    let hang = "alias.hang=!sleep 30";
    let started = Instant::now();
    let outcome = super::git_raw_until(
        repo.path().to_str().unwrap(),
        &["-c", hang.as_ref(), "hang"],
        started + Duration::from_secs(1),
    );
    let elapsed = started.elapsed();
    let refusal = outcome.expect_err("a hung Git must not report an exit");
    assert_eq!(refusal.code, "git_unavailable");
    assert!(refusal.message.contains("deadline"), "{refusal}");
    assert!(
        elapsed < Duration::from_secs(5),
        "returned after {elapsed:?}"
    );

    #[cfg(unix)]
    {
        let pid = std::fs::read_to_string(repo.path().join("git-root.pid"))
            .expect("Git alias must identify a direct child in its own group")
            .trim()
            .parse::<libc::id_t>()
            .unwrap();
        assert_ne!(pid, 0);
        let limit = Instant::now() + Duration::from_secs(5);
        loop {
            let mut info = std::mem::MaybeUninit::uninit();
            // Observe the recorded Git child without consuming its status.
            let result = unsafe {
                libc::waitid(
                    libc::P_PID,
                    pid,
                    info.as_mut_ptr(),
                    libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
                )
            };
            if result == -1 {
                let error = std::io::Error::last_os_error();
                if error.raw_os_error() == Some(libc::ECHILD) {
                    break;
                }
                assert_eq!(error.kind(), std::io::ErrorKind::Interrupted);
            }
            assert!(Instant::now() < limit, "Git root {pid} was not reaped");
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

#[cfg(windows)]
#[test]
fn windows_teardown_owner_checks_pid_and_start_time() {
    use super::{
        begin_worktree_teardown, teardown_owner_start_time, worktree_bridge_teardown_path,
    };
    use std::fs;

    let scratch = prefrontal_test_support::ScratchDir::new("teardown-owner");
    let checkout = scratch.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let checkout = checkout.to_str().unwrap();
    let marker = worktree_bridge_teardown_path(checkout);
    let owner = live_other_process();
    let pid = owner.id();
    let start = teardown_owner_start_time(i64::from(pid)).unwrap();
    assert!(start.starts_with("windows-v1-"), "{start}");
    let body = format!("pid={pid}\nstart={start}\n");
    fs::write(&marker, &body).unwrap();
    assert_eq!(
        begin_worktree_teardown(checkout).unwrap_err(),
        "worktree teardown is already claimed"
    );
    assert_eq!(fs::read_to_string(&marker).unwrap(), body);

    fs::write(&marker, format!("pid={pid}\nstart=windows-v1-1\n")).unwrap();
    let guard = begin_worktree_teardown(checkout).unwrap().unwrap();
    let new_body = fs::read_to_string(&marker).unwrap();
    assert!(new_body.contains("\nstart=windows-v1-"), "{new_body}");
    assert!(new_body.starts_with(&format!("pid={}\n", std::process::id())));
    drop(guard);
    stop(owner);
    assert!(!std::path::Path::new(&marker).exists());
}

use crate::worker_liveness::stall_watchdog::{
    self, InFlightTool, ProcessProbe, StallProbe, SystemStallProbe,
};
use crate::worktree::activity::skip_removal_given;
use std::path::Path;
use std::process::Command;
use std::sync::Mutex;
use std::time::{Duration, Instant};

#[test]
fn windows_finds_a_program_in_a_checkout_without_calling_ps() {
    const CHILD: &str = "PREFRONTAL_TEST_NO_PS_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let scratch = prefrontal_test_support::ScratchDir::new("no-ps");
        prefrontal_test_support::write_fake_tool(
            scratch.path(),
            "ps",
            "#!/bin/sh\nprintf called > ps-called\n",
        )
        .unwrap();
        let path = std::env::var_os("PATH").unwrap_or_default();
        let path = std::env::join_paths(
            std::iter::once(scratch.path().to_path_buf()).chain(std::env::split_paths(&path)),
        )
        .unwrap();
        let output = Command::new(prefrontal_test_support::current_test_exe().unwrap())
            .args(["--exact", "cross_module_tests::process_probe_tests::windows_finds_a_program_in_a_checkout_without_calling_ps"])
            .env(CHILD, "1")
            .env("PATH", path)
            .current_dir(scratch.path())
            .output().unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed; 0 failed"),
            "{stdout}\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }

    let root = std::env::current_dir().unwrap();
    let marker = root.join("ps-called");
    assert!(Command::new("ps").status().unwrap().success());
    assert_eq!(std::fs::read_to_string(&marker).unwrap(), "called");
    std::fs::remove_file(&marker).unwrap();

    let checkout = root.join("checkout");
    let nested = checkout.join("crates/app");
    std::fs::create_dir_all(&nested).unwrap();
    std::fs::create_dir(root.join("checkout-2")).unwrap();
    let deadline = Instant::now() + Duration::from_secs(2);
    let tool = InFlightTool {
        key: "tool".into(),
        name: "bash".into(),
        started_at: None,
        arguments: None,
        command: None,
        pending_empty_input: false,
    };
    assert!(matches!(
        SystemStallProbe::default().process(&tool, Some(&checkout), 0, deadline),
        ProcessProbe::Unavailable(error) if error.contains("unsupported")
    ));
    let live = |path: &Path| stall_watchdog::live_process_in_worktree(path).unwrap();
    assert_eq!(live(&checkout), None);
    let mut program = Command::new("ping")
        .args(["-n", "60", "127.0.0.1"])
        .current_dir(&nested)
        .stdout(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let pid = program.id();
    let seen = (
        live(&checkout),
        live(&root.join("checkout-2")),
        stall_watchdog::live_cargo_in_checkout(&checkout).unwrap(),
        stall_watchdog::checkout_process_commands(&checkout).unwrap(),
        stall_watchdog::process_cwd_snapshot().unwrap(),
    );
    let refusal = Mutex::new(String::new());
    let kept = skip_removal_given(&checkout, 0, Ok(seen.0), Some(&refusal));
    program.kill().unwrap();
    program.wait().unwrap();

    assert_eq!(seen.0, Some(pid));
    assert_eq!(seen.1, None, "a neighbour with the same prefix is free");
    assert_eq!(seen.2, None, "the program is no compiler");
    assert_eq!(seen.3.len(), 1, "{:?}", seen.3);
    assert_eq!(seen.3[0].0, pid);
    assert!(seen.3[0].1.eq_ignore_ascii_case("ping.exe"), "{:?}", seen.3);
    assert!(seen.4.iter().any(|(found, folder)| {
        *found == pid && prefrontal_process::paths_equal(folder, &nested)
    }));
    assert!(kept);
    assert_eq!(
        refusal.into_inner().unwrap(),
        format!("live process pid={pid} has cwd inside the worktree")
    );
    assert_eq!(live(&checkout), None);
    assert!(!skip_removal_given(&checkout, 0, Ok(None), None));
    assert!(!marker.exists(), "a process probe started ps.exe");
}

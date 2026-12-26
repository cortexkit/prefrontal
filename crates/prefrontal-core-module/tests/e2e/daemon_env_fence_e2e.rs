#![forbid(unsafe_code)]

//! Proof that a test-spawned `ck-subc` daemon started through
//! `prefrontal_test_support::SubcDaemonBinary::command` writes nothing under the
//! data home the process environment points at.
//!
//! The leak this guards: a spawned daemon resolves its own paths from the
//! environment, and a rig that isolated only the connection file left the
//! daemon's run dir (and so `run/logs/subc.<date>.log`, the file `ck module
//! logs` and the doctors read) in the operator's production data home. Here
//! the process environment itself plays the production desk — an unfenced
//! spawn would inherit it — so the assertion watches the one place the leak
//! used to land.
//!
//! `#[ignore]` by default (builds subc-core in ../subconscious):
//!   cargo test -p prefrontal-core-module --features fault-seams,test-support --test e2e daemon_env_fence_e2e:: -- --ignored --nocapture

use crate::common;

use std::{path::Path, process::Stdio, time::Duration};

use common::{unique_temp_dir, SETUP_TIMEOUT};

/// The daemon names its log `subc.log` or `subc.YYYY-MM-DD.log` depending on
/// sibling vintage; either name proves the run dir, any other file does not.
fn daemon_log_present(log_dir: &Path) -> bool {
    std::fs::read_dir(log_dir).is_ok_and(|entries| {
        entries.filter_map(Result::ok).any(|entry| {
            let name = entry.file_name();
            let name = name.to_string_lossy();
            name == "subc.log"
                || (name.starts_with("subc.")
                    && name.ends_with(".log")
                    && name.len() == "subc.YYYY-MM-DD.log".len())
        })
    })
}

#[tokio::test]
#[ignore = "builds and spawns a real ck-subc daemon; run via the e2e gate phase"]
async fn fenced_spawn_writes_no_logs_under_the_process_data_home() {
    let subc_core = prefrontal_test_support::SubcDaemonBinary::build();
    let rig = unique_temp_dir("subc-env-fence");
    let production_home = rig.join("production-home");
    let daemon_scratch = rig.join("daemon");
    std::fs::create_dir_all(&production_home).unwrap();
    std::fs::create_dir_all(&daemon_scratch).unwrap();

    // Point this process's ambient roots at the sentinel "production" desk.
    // `daemon_run_dir()` resolves XDG_DATA_HOME, then HOME/.local/share, so an
    // unfenced spawn inheriting this environment would open
    // <production_home>/.local/share/cortexkit/run/logs/subc.<date>.log.
    // Set after the build so cargo's own HOME-dependent resolution
    // (registry cache) is untouched, and restored right after spawn because
    // the child captures its environment at exec.
    let saved_home = std::env::var_os("HOME");
    let saved_xdg_data_home = std::env::var_os("XDG_DATA_HOME");
    std::env::set_var("HOME", &production_home);
    std::env::remove_var("XDG_DATA_HOME");

    let child = subc_core
        .command(&daemon_scratch)
        .env("SUBC_PORT", "0")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .expect("spawn ck-subc");

    match saved_home {
        Some(value) => std::env::set_var("HOME", value),
        None => std::env::remove_var("HOME"),
    }
    if let Some(value) = saved_xdg_data_home {
        std::env::set_var("XDG_DATA_HOME", value);
    }

    // No config file anywhere under the fenced XDG_CONFIG_HOME, so the daemon
    // boots with defaults (no modules) and still opens its dated log at boot.
    let connection_file = daemon_scratch.join("runtime/subc-connection.json");
    let deadline = tokio::time::Instant::now() + SETUP_TIMEOUT;
    while !connection_file.exists() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "daemon did not publish a connection file within {SETUP_TIMEOUT:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Positive control: the daemon's own dated log must appear under the
    // FENCED data home, proving the run dir was redirected rather than the
    // daemon merely staying silent everywhere.
    let rig_log_dir = daemon_scratch.join("data/cortexkit/run/logs");
    while !daemon_log_present(&rig_log_dir) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "daemon log did not appear under the fenced data home at {}",
            rig_log_dir.display()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // The daemon opens its log sink at boot, before publishing the connection
    // file, so by now any leak into the production data home has happened.
    let production_logs = production_home.join(".local/share/cortexkit/run/logs");
    assert!(
        !daemon_log_present(&production_logs),
        "fenced daemon wrote a subc log under the production data home at {}",
        production_logs.display()
    );
    assert!(
        !production_home.join(".local/share/cortexkit").exists(),
        "fenced daemon created a cortexkit tree under the production home at {}",
        production_home.display()
    );

    drop(child);
    let _ = std::fs::remove_dir_all(&rig);
}

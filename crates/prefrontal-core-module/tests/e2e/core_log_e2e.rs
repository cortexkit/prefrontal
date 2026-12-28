#![forbid(unsafe_code)]

//! Core's tracing subscriber, observed from outside the process.
//!
//! The binary must install a tracing subscriber that makes library warnings
//! observable on its stderr. Without the subscriber, the event is discarded.
//!
//! To reproduce just this test:
//!   cargo nextest run -p prefrontal-core-module --features fault-seams,test-support --test e2e --run-ignored all core_log_e2e::

use std::time::{Duration, Instant};

use super::manager_llm_runner_substrate_e2e::init_git_project_at;
use crate::common::host_rig::{HostState, Rig};

const EXPECTED: &str = prefrontal_core::module_name!(
    "[",
    "] WARN prefrontal_ground::entorhinal_residence: \
     Entorhinal residence watch lost; reconnecting from the last applied cursor"
);

fn last_lines(log: &str, count: usize) -> String {
    let lines: Vec<&str> = log.lines().collect();
    lines[lines.len().saturating_sub(count)..].join("\n")
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn a_library_event_reaches_core_stderr() {
    let rig = Rig::start_with_projects_registry(
        "prefrontal-core-log",
        "core-log",
        HostState::default(),
        |root| {
            init_git_project_at(root);
        },
    )
    .await;
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let log = rig.daemon.module_stderr_log();
        // The daemon prefixes each captured stderr line with its own timestamp.
        if log.lines().any(|line| {
            line.split_once(' ').is_some_and(|(_, rest)| {
                rest.starts_with(EXPECTED)
                    && rest.contains("unsupported_by_e2e_stand_in")
                    && rest.contains("agent.where_watch")
            })
        }) {
            eprintln!("core wrote: {EXPECTED}");
            break;
        }
        assert!(
            Instant::now() < deadline,
            "core's stderr has no library warning {EXPECTED:?}; last 40 lines:\n{}",
            last_lines(&log, 40)
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

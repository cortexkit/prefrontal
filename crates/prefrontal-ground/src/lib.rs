#![recursion_limit = "256"]

//! Checkouts and git, the bus, settings, catalog files, knowhow and route opening:
//! the modules of the Prefrontal runtime that need nothing from the work service.

pub use futures_util::future::BoxFuture;

pub mod agent_facts;
pub mod agent_purpose;
pub mod artifact_preservation;
pub mod artifacts_v2;
#[path = "render/ask/mod.rs"]
pub mod ask_render;
pub mod attachment_full;
pub mod attachment_thumbnail;
pub mod attachments;
pub mod background_owner;
pub mod basal_core_client;
#[path = "render/board/mod.rs"]
pub mod board_render;
pub mod boot_breaker;
pub mod bounded_process;
#[cfg(any(test, feature = "test-support"))]
#[path = "broca_0_7_samples_tests.rs"]
pub mod broca_0_7_samples;
#[cfg(any(test, feature = "test-support"))]
#[path = "broca_head_provider_code_samples_tests.rs"]
pub mod broca_head_provider_code_samples;
#[cfg(any(test, feature = "test-support"))]
#[path = "broca_held_calls_status_samples_tests.rs"]
pub mod broca_held_calls_status_samples;
#[cfg(any(test, feature = "test-support"))]
#[path = "broca_immediate_turn_samples_tests.rs"]
pub mod broca_immediate_turn_samples;
#[cfg(any(test, feature = "test-support"))]
#[path = "broca_media_samples_tests.rs"]
pub mod broca_media_samples;
#[cfg(any(test, feature = "test-support"))]
#[path = "broca_model_fallback_samples_tests.rs"]
pub mod broca_model_fallback_samples;
#[cfg(any(test, feature = "test-support"))]
#[path = "broca_read_role_samples_tests.rs"]
pub mod broca_read_role_samples;
#[cfg(any(test, feature = "test-support"))]
#[path = "broca_refusal_samples_tests.rs"]
pub mod broca_refusal_samples;
#[cfg(any(test, feature = "test-support"))]
#[path = "broca_rich_ui_stamp_samples_tests.rs"]
pub mod broca_rich_ui_stamp_samples;
#[cfg(any(test, feature = "test-support"))]
#[path = "broca_run_awaits_samples_tests.rs"]
pub mod broca_run_awaits_samples;
#[cfg(any(test, feature = "test-support"))]
#[path = "broca_run_error_cause_samples_tests.rs"]
pub mod broca_run_error_cause_samples;
#[cfg(any(test, feature = "test-support"))]
#[path = "broca_send_ids_samples_tests.rs"]
pub mod broca_send_ids_samples;
#[cfg(any(test, feature = "test-support"))]
#[path = "broca_session_change_fixtures_tests.rs"]
pub mod broca_session_change_fixtures;
#[cfg(any(test, feature = "test-support"))]
#[path = "broca_subscribe_flatten_samples_tests.rs"]
pub mod broca_subscribe_flatten_samples;
#[cfg(any(test, feature = "test-support"))]
#[path = "broca_tool_outage_samples_tests.rs"]
pub mod broca_tool_outage_samples;
#[cfg(any(test, feature = "test-support"))]
#[path = "broca_turn_system_samples_tests.rs"]
pub mod broca_turn_system_samples;
pub mod build_budget;
pub mod bus;
pub mod call_keepalive;
pub mod callosum_consumer;
pub mod catalog_blob;
pub mod catalog_flow;
pub mod catalog_follower;
pub mod catalog_generation;
pub mod catalog_github_skill;
pub mod catalog_skill;
pub mod catalog_version;
pub mod cause_answer;
pub mod changed_text;
pub mod clock;
pub mod command_deadline;
pub mod commit_tree;
pub mod consent_client;
#[cfg(any(test, feature = "test-support"))]
#[path = "consent_test_support_tests.rs"]
pub mod consent_test_support;
pub mod core_config;
pub mod daemon_log;
pub mod data_folder;
pub mod delivery_review;
pub mod deployment_measurement;
pub mod diagnostics_writes;
pub mod digest_events;
pub mod digest_hex;
pub mod disk_truth;
pub mod display_tags;
pub mod engram_catalog;
pub mod enqueue_gate;
pub mod entorhinal_residence;
pub mod entorhinal_route;
pub mod entorhinal_session_service;
pub mod external_rooms;
pub mod flow_approvals;
pub mod flow_presence;
pub mod flow_relay;
pub mod flow_templates;
pub mod folder_browse;
pub mod gather;
pub mod git_input;
pub mod git_numstat;
pub mod git_policy;
pub mod harness_attach;
pub mod harness_controls;
pub mod harness_delivery_ops;
pub mod harness_display;
pub mod head_directory;
pub mod head_workspace;
pub mod heap_future;
pub mod host_boot;
pub mod host_name;
pub mod internal_docs;
mod internet_http;
pub mod jsonc;
pub mod knowhow;
pub mod launch_admission;
pub mod lock_recovery;
#[cfg(any(test, feature = "test-support"))]
#[path = "log_capture_tests.rs"]
pub mod log_capture;
pub mod log_throttle;
pub mod machine_binding;
pub mod markdown_code;
pub mod markers;
pub mod module_config;
#[cfg(any(test, feature = "test-support"))]
#[path = "not_delivered_step2_samples_tests.rs"]
pub mod not_delivered_step2_samples;
pub mod op_error;
pub mod operator_file;
pub mod outbound_scope;
pub mod parked_ask_prompt;
pub mod peer_presence;
pub mod peer_thread;
#[path = "render/persona/mod.rs"]
pub mod persona_render;
pub mod persona_skill;
pub mod policy;
pub mod presence;
pub mod presence_delivery;
pub mod primary_session_evidence;
pub mod private_state;
pub mod process_incarnation;
pub mod program_step_hooks;
pub mod project_information;
pub mod project_revalidation;
pub mod project_root_guard;
pub mod project_worker_slots;
pub mod projects_consumer;
pub mod prompt_path_tokens;
pub mod prose_sentences;
pub mod provider_consent_decision;
pub mod push_auth;
pub mod push_sender;
pub mod reader_result;
pub mod reconcile_driver;
pub mod relay_custody;
pub mod remote_exec_policy;
pub mod remote_workspaces;
pub mod repository;
pub mod residence;
pub mod revalidation;
pub mod revision_token;
pub mod rich_ui_carrier;
#[path = "render/rooms/mod.rs"]
pub mod rooms_render;
pub mod route_open;
pub mod routing_target;
pub mod routing_wire;
pub mod runner_bind_identity;
pub mod runner_head_runtime;
#[cfg(any(test, feature = "test-support"))]
#[path = "runner_restart_resume_samples_tests.rs"]
pub mod runner_restart_resume_samples;
#[cfg(any(test, feature = "test-support"))]
#[path = "runner_send_early_samples_tests.rs"]
pub mod runner_send_early_samples;
pub mod runtime_lag;
pub mod schedule_driver;
pub mod schedule_driver_contract;
pub mod scope_bind_proof;
pub mod scope_pokes;
pub mod scope_record;
#[cfg(any(test, feature = "test-support"))]
#[path = "send_promote_v2_samples_tests.rs"]
pub mod send_promote_v2_samples;
pub mod session_activity;
pub mod session_notice;
pub mod session_ref;
pub mod shell_command;
pub mod short_model_calls;
pub mod shutdown;
pub mod sidekick_answers;
#[path = "render/sidekick_task_progress.rs"]
pub mod sidekick_task_progress;
pub mod skill_inventory;
pub mod state_token;
pub mod status_line;
pub mod store_clock;
pub mod system_reminder;
pub mod task_output;
#[cfg(any(test, feature = "test-support"))]
#[path = "test_heap_tests.rs"]
pub mod test_heap;
pub mod test_mode;
pub mod test_paths;
pub mod text_bounds;
#[cfg(any(test, feature = "test-support"))]
#[path = "thalamus_tool_result_errors_samples_tests.rs"]
pub mod thalamus_tool_result_errors_samples;
pub mod tool_provider_errors;
pub mod tool_provider_route;
pub mod tool_provider_wire;
pub mod tool_result_pages;
pub mod tracked_io;
pub mod upgrade_readiness;
pub mod vault_connection;
pub mod wake_external_events;
pub mod web_search_relay;
pub mod window_check;
pub mod work_allow_paths;
#[path = "render/work_output/mod.rs"]
pub mod work_output_render;
pub mod work_title;
pub mod worker_escape;
pub mod worker_prompt;
pub mod worktree;
pub mod worktree_reclaim;
pub mod data_home {
    #[cfg(unix)]
    use std::ffi::OsStr;
    use std::path::PathBuf;

    /// Controls whether a caller accepts non-UTF-8 values and an empty `HOME` on Unix.
    #[derive(Clone, Copy)]
    pub struct Rule {
        pub utf8_only: bool,
        pub allow_empty_home: bool,
    }

    pub const WORKTREE: Rule = Rule {
        utf8_only: true,
        allow_empty_home: true,
    };
    pub const DAEMON_LOG: Rule = Rule {
        utf8_only: false,
        allow_empty_home: false,
    };

    /// Resolve the platform data home, leaving any Unix fallback to the caller.
    pub fn resolve(rule: Rule) -> Option<PathBuf> {
        #[cfg(unix)]
        return resolve_unix(
            std::env::var_os("XDG_DATA_HOME").as_deref(),
            std::env::var_os("HOME").as_deref(),
            rule,
        );
        #[cfg(windows)]
        {
            let _ = rule;
            Some(cortexkit_store_types::resolve_data_home().into())
        }
    }

    /// The Unix rule without reading the environment, so callers' tests can
    /// pin results for given `XDG_DATA_HOME` and `HOME` values.
    #[cfg(unix)]
    pub fn resolve_unix(xdg: Option<&OsStr>, home: Option<&OsStr>, rule: Rule) -> Option<PathBuf> {
        let readable = |value: &&OsStr| !rule.utf8_only || value.to_str().is_some();
        xdg.filter(readable)
            .filter(|value| !value.is_empty())
            .map(PathBuf::from)
            .or_else(|| {
                home.filter(readable)
                    .filter(|value| rule.allow_empty_home || !value.is_empty())
                    .map(|value| PathBuf::from(value).join(".local").join("share"))
            })
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use crate::{artifact_preservation, daemon_log, worktree};

        #[cfg(unix)]
        #[test]
        fn unix_data_home_path_goldens() {
            use std::os::unix::ffi::OsStrExt;

            // Case, XDG_DATA_HOME, HOME, worktree path bytes, artifact path bytes, log path bytes.
            type Golden<'a> = (
                &'a str,
                Option<&'a [u8]>,
                Option<&'a [u8]>,
                &'a [u8],
                &'a [u8],
                Option<&'a [u8]>,
            );
            let cases: [Golden<'_>; 6] = [
                (
                    "nonempty XDG",
                    Some(b"/data"),
                    Some(b"/home/example"),
                    b"/data/cortexkit/alfonso/worktrees",
                    b"/data/cortexkit/prefrontal/preserved-artifacts",
                    Some(b"/data/cortexkit/prefrontal/daemon.log"),
                ),
                (
                    "unset XDG",
                    None,
                    Some(b"/home/example"),
                    b"/home/example/.local/share/cortexkit/alfonso/worktrees",
                    b"/home/example/.local/share/cortexkit/prefrontal/preserved-artifacts",
                    Some(b"/home/example/.local/share/cortexkit/prefrontal/daemon.log"),
                ),
                (
                    "empty XDG",
                    Some(b""),
                    Some(b"/home/example"),
                    b"/home/example/.local/share/cortexkit/alfonso/worktrees",
                    b"/home/example/.local/share/cortexkit/prefrontal/preserved-artifacts",
                    Some(b"/home/example/.local/share/cortexkit/prefrontal/daemon.log"),
                ),
                (
                    "both unset",
                    None,
                    None,
                    b"./.local/share/cortexkit/alfonso/worktrees",
                    b"./.local/share/cortexkit/prefrontal/preserved-artifacts",
                    None,
                ),
                (
                    "empty HOME",
                    None,
                    Some(b""),
                    b".local/share/cortexkit/alfonso/worktrees",
                    b".local/share/cortexkit/prefrontal/preserved-artifacts",
                    None,
                ),
                (
                    "both non-UTF-8",
                    Some(b"/data\xff"),
                    Some(b"/home\xff"),
                    b"./.local/share/cortexkit/alfonso/worktrees",
                    b"./.local/share/cortexkit/prefrontal/preserved-artifacts",
                    Some(b"/data\xff/cortexkit/prefrontal/daemon.log"),
                ),
            ];
            for (case, xdg, home, worktree_path, artifacts_path, log_path) in cases {
                let home_for = |rule| {
                    resolve_unix(
                        xdg.map(OsStr::from_bytes),
                        home.map(OsStr::from_bytes),
                        rule,
                    )
                };
                let actual = worktree::worktree_root_under(home_for(WORKTREE));
                assert_eq!(actual.as_os_str().as_bytes(), worktree_path, "{case}");
                let actual = artifact_preservation::artifacts_root_under(home_for(WORKTREE));
                assert_eq!(actual.as_os_str().as_bytes(), artifacts_path, "{case}");
                let actual = daemon_log::log_path_under(home_for(DAEMON_LOG));
                if let Some(expected) = log_path {
                    assert_eq!(actual.unwrap().as_os_str().as_bytes(), expected, "{case}");
                } else {
                    let error = actual.unwrap_err();
                    assert_eq!(error.kind(), std::io::ErrorKind::NotFound, "{case}");
                    assert_eq!(
                        error.to_string(),
                        "HOME and XDG_DATA_HOME are both unavailable",
                        "{case}"
                    );
                }
            }
        }

        #[cfg(windows)]
        #[test]
        fn windows_paths_use_the_sdk_data_home() {
            let sdk = PathBuf::from(cortexkit_store_types::resolve_data_home());
            assert_eq!(
                worktree::worktree_root_under(resolve(WORKTREE)),
                sdk.join("cortexkit").join("alfonso").join("worktrees"),
            );
            let module_home = sdk.join("cortexkit").join("prefrontal");
            assert_eq!(
                artifact_preservation::artifacts_root_under(resolve(WORKTREE)),
                module_home.join("preserved-artifacts"),
            );
            assert_eq!(
                daemon_log::log_path_under(resolve(DAEMON_LOG)).unwrap(),
                module_home.join("daemon.log"),
            );
        }
    }
}

/// Home for legacy user-relative paths, not for locating module config or data.
/// On Unix, missing `HOME` must not fall through to the account database.
pub fn user_home() -> Option<std::path::PathBuf> {
    #[cfg(windows)]
    return std::env::home_dir();
    #[cfg(not(windows))]
    std::env::var_os("HOME").map(Into::into)
}

#[cfg(test)]
mod user_home_tests {
    #[test]
    fn resolves_legacy_user_paths_without_using_xdg() {
        use prefrontal_test_support::{current_test_exe, fenced_command, ScratchDir};

        const CHILD: &str = "PREFRONTAL_USER_HOME_TEST";
        if let Some(case) = std::env::var_os(CHILD) {
            let root =
                std::path::PathBuf::from(std::env::var_os("PREFRONTAL_HOME_TEST_ROOT").unwrap());
            let expected = if cfg!(windows) {
                Some(root.join("profile"))
            } else if case == "home-present" {
                Some(root.join("home"))
            } else {
                None
            };
            assert_eq!(super::user_home(), expected);
            return;
        }

        let scratch = ScratchDir::new("legacy-user-home");
        std::fs::create_dir(scratch.path().join("profile")).unwrap();
        for case in ["home-present", "home-missing"] {
            let mut child = fenced_command(current_test_exe().unwrap(), scratch.path());
            child
                .args([
                    "--exact",
                    "user_home_tests::resolves_legacy_user_paths_without_using_xdg",
                ])
                .env(CHILD, case)
                .env("PREFRONTAL_HOME_TEST_ROOT", scratch.path())
                .env("USERPROFILE", scratch.path().join("profile"));
            if case == "home-missing" {
                child.env_remove("HOME");
            }
            let output = child.output().unwrap();
            let stdout = String::from_utf8_lossy(&output.stdout);
            assert!(
                output.status.success() && stdout.contains("1 passed"),
                "{case}: {stdout}\n{}",
                String::from_utf8_lossy(&output.stderr)
            );
        }
    }
}

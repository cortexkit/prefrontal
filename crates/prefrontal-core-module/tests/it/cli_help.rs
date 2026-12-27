//! `--help`, `-h`, `--version` and unknown-option handling for the real binary.
//!
//! Help and version must win over every other argument without touching a
//! store or the daemon, so every run points HOME at a fresh scratch directory
//! with no connection file in it: success there proves nothing was read.

use std::path::Path;
use std::process::{Command, Output};

use prefrontal_core_module::startup_args::{self, CliOption};

fn run(home: &Path, args: &[String]) -> Output {
    let binary =
        prefrontal_test_support::stage_test_binary(Path::new(env!("CARGO_BIN_EXE_ck-prefrontal")));
    let mut command = Command::new(binary);
    command
        .env("HOME", home)
        .env("XDG_DATA_HOME", home.join("data"))
        .env("XDG_CONFIG_HOME", home.join("xdg"))
        .args(args);
    command.output().unwrap()
}

fn home_is_untouched(home: &Path, context: &str) {
    let leftovers: Vec<_> = std::fs::read_dir(home)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    assert!(leftovers.is_empty(), "{context}: {leftovers:?}");
}

fn argv_for(option: &CliOption) -> Vec<String> {
    let mut argv = vec![option.flag.to_string()];
    if let Some(value) = option.value {
        for token in value.split_whitespace() {
            if token.starts_with('<') {
                argv.push("dummy".to_string());
            }
        }
    }
    argv.push("--help".to_string());
    argv
}

#[test]
fn help_prints_usage_to_stdout_and_exits_zero() {
    let scratch = prefrontal_test_support::ScratchDir::new("cli-help");
    let output = run(scratch.path(), &["--help".to_string()]);
    assert!(output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert_eq!(stdout, startup_args::usage_text());
    assert!(output.stderr.is_empty());
    home_is_untouched(scratch.path(), "--help");
}

#[test]
fn h_is_an_alias_for_help() {
    let scratch = prefrontal_test_support::ScratchDir::new("cli-h-alias");
    let output = run(scratch.path(), &["-h".to_string()]);
    assert!(output.status.success());
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        startup_args::usage_text()
    );
    assert!(output.stderr.is_empty());
    home_is_untouched(scratch.path(), "-h");
}

#[test]
fn manifest_prints_the_registration_manifest_offline() {
    let scratch = prefrontal_test_support::ScratchDir::new("cli-manifest");
    let output = run(scratch.path(), &["--manifest".to_string()]);
    assert!(output.status.success(), "{output:?}");
    let manifest: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(manifest.get("protocol_ver").is_some(), "{manifest}");
    assert!(manifest.get("operation_kinds").is_none(), "{manifest}");
}

#[test]
fn causes_print_the_reviewed_list_offline() {
    let scratch = prefrontal_test_support::ScratchDir::new("cli-causes");
    let output = run(scratch.path(), &["--causes".to_string()]);
    let reviewed: prefrontal_core::causes::CauseList = serde_json::from_slice(include_bytes!(
        "../../../../test-vectors/causes-prefrontal-v1/causes.json"
    ))
    .unwrap();
    assert!(output.status.success(), "{output:?}");
    assert_eq!(output.stdout, reviewed.to_json().as_bytes());
    assert!(output.stderr.is_empty());
    home_is_untouched(scratch.path(), "--causes");
}

/// The end-to-end tests start this same program and call the diagnostic
/// operations, so it must be built with the `test-support` feature.
#[test]
fn the_program_under_test_advertises_the_diagnostic_operations() {
    let scratch = prefrontal_test_support::ScratchDir::new("cli-diagnostics");
    let output = run(scratch.path(), &["--manifest".to_string()]);
    assert!(output.status.success(), "{output:?}");
    let manifest = String::from_utf8(output.stdout).unwrap();
    for operation in prefrontal_core_module::diagnostic_ops::OPERATIONS {
        assert!(
            manifest.contains(&format!("\"{operation}\"")),
            "{operation}"
        );
    }
}

#[test]
fn version_prints_name_and_version_and_exits_zero() {
    let scratch = prefrontal_test_support::ScratchDir::new("cli-version");
    let output = run(scratch.path(), &["--version".to_string()]);
    assert!(output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert_eq!(stdout.trim_end(), startup_args::version_text());
    assert!(output.stderr.is_empty());
    home_is_untouched(scratch.path(), "--version");
}

#[test]
fn unknown_options_are_refused_by_name() {
    let scratch = prefrontal_test_support::ScratchDir::new("cli-unknown");
    for bogus in ["--bogus", "--json"] {
        let output = run(scratch.path(), &[bogus.to_string()]);
        assert!(!output.status.success(), "{bogus}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains(bogus), "{stderr}");
        assert!(stderr.contains("ck-prefrontal --help"), "{stderr}");
        assert!(output.stdout.is_empty());
    }
}

#[test]
fn missing_subc_names_the_argument_and_points_at_help() {
    let scratch = prefrontal_test_support::ScratchDir::new("cli-missing-subc");
    let output = run(scratch.path(), &[]);
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("--subc"), "{stderr}");
    assert!(stderr.contains("ck-prefrontal --help"), "{stderr}");
}

#[test]
fn every_documented_flag_yields_to_help() {
    let scratch = prefrontal_test_support::ScratchDir::new("cli-every-flag-helps");
    for option in startup_args::CLI_OPTIONS {
        let argv = argv_for(option);
        let output = run(scratch.path(), &argv);
        assert!(output.status.success(), "{argv:?}");
        assert_eq!(
            String::from_utf8_lossy(&output.stdout),
            startup_args::usage_text(),
            "{argv:?}"
        );
        assert!(output.stderr.is_empty(), "{argv:?}");
    }
    home_is_untouched(scratch.path(), "every flag with --help");
}

//! Run config checking and startup migration against isolated user settings.

use std::path::Path;
use std::process::Output;

use prefrontal_test_support::{fenced_command, fenced_subc_env_dir, stage_test_binary};

fn run(home: &Path, xdg: bool, check_only: bool) -> Output {
    let binary = stage_test_binary(Path::new(env!("CARGO_BIN_EXE_ck-prefrontal")));
    let mut command = fenced_command(binary, home);
    if !xdg {
        // Exercise HOME even when Windows would normally prefer a roaming profile.
        command
            .env_remove("XDG_CONFIG_HOME")
            .env_remove("APPDATA")
            .env_remove("USERPROFILE");
    }
    if check_only {
        command.arg("--check-config");
    } else {
        command
            .arg("--subc")
            .arg(home.join("missing-connection-file"));
    }
    command.output().unwrap()
}

#[test]
fn managed_config_cli_checks_only_prefrontal_at_xdg_or_home() {
    for xdg in [false, true] {
        let scratch = prefrontal_test_support::ScratchDir::new("managed-config-cli");
        let directory = if xdg {
            fenced_subc_env_dir(scratch.path(), "XDG_CONFIG_HOME")
        } else {
            fenced_subc_env_dir(scratch.path(), "HOME").join(".config")
        }
        .join("cortexkit");
        std::fs::create_dir_all(&directory).unwrap();
        std::fs::write(
            directory.join("alfonso.jsonc"),
            "old settings must never be parsed",
        )
        .unwrap();
        let path = directory.join("prefrontal.jsonc");
        std::fs::write(&path, r#"{"remote_exec":{"enabled":true}}"#).unwrap();
        let output = run(scratch.path(), xdg, true);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        std::fs::write(&path, r#"{"plans":{"apply_at_next_view":"old"}}"#).unwrap();
        let output = run(scratch.path(), xdg, true);
        assert!(!output.status.success());
        let message = String::from_utf8_lossy(&output.stderr);
        assert!(message.contains("apply_at_next_view"), "{message}");
    }
}

#[test]
fn managed_config_startup_converts_before_connecting() {
    let scratch = prefrontal_test_support::ScratchDir::new("managed-conversion-cli");
    let directory = fenced_subc_env_dir(scratch.path(), "XDG_CONFIG_HOME").join("cortexkit");
    std::fs::create_dir_all(&directory).unwrap();
    let path = directory.join("prefrontal.jsonc");
    let old = r#"{"disabled_tools":[/* preserve this */ "board"],"agent_nodark":{"enabled":true},"background_task":{"provider_concurrency":{"anthropic":2},"maxDepth":4}}"#;
    std::fs::write(&path, old).unwrap();
    let checked = run(scratch.path(), true, true);
    let stderr = String::from_utf8_lossy(&checked.stderr);
    assert!(checked.status.success(), "{stderr}");
    assert!(stderr.contains("/background_task"), "{stderr}");
    assert_eq!(std::fs::read_to_string(&path).unwrap(), old);
    let output = run(scratch.path(), true, false);
    assert!(
        !output.status.success(),
        "the daemon connection file is absent"
    );
    let converted = std::fs::read_to_string(&path).unwrap();
    assert!(converted.contains("/* preserve this */"));
    assert!(!converted.contains("disabled_tools"), "{converted}");
    assert!(!converted.contains("agent_nodark"), "{converted}");
    assert!(!converted.contains("background_task"), "{converted}");
    assert!(converted.contains("\"max_depth\": 4"), "{converted}");
    assert!(run(scratch.path(), true, true).status.success());
}

#[test]
fn managed_config_startup_removes_and_logs_retired_flows() {
    let scratch = prefrontal_test_support::ScratchDir::new("managed-conversion-flows");
    let directory = fenced_subc_env_dir(scratch.path(), "XDG_CONFIG_HOME").join("cortexkit");
    std::fs::create_dir_all(&directory).unwrap();
    let path = directory.join("prefrontal.jsonc");
    std::fs::write(
        &path,
        r#"{"flows":{"install":{"self":"ask","workspace":"allow","net_hosts":["example.com"],"llm_token_cap_ceiling":1024}},"plans":{"apply_at_next_view":false}}"#,
    )
    .unwrap();

    let output = run(scratch.path(), true, false);
    assert!(
        !output.status.success(),
        "the daemon connection file is absent"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    let lines: Vec<_> = stderr
        .lines()
        .filter(|line| line.contains("/flows"))
        .collect();
    assert_eq!(lines.len(), 1, "{stderr}");
    assert!(lines[0].contains(&*path.to_string_lossy()), "{stderr}");
    let converted = std::fs::read_to_string(&path).unwrap();
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&converted).unwrap(),
        serde_json::json!({"plans":{"apply_at_next_view":false}})
    );
    let checked = run(scratch.path(), true, true);
    assert!(
        checked.status.success(),
        "{}",
        String::from_utf8_lossy(&checked.stderr)
    );

    let next_start = run(scratch.path(), true, false);
    let stderr = String::from_utf8_lossy(&next_start.stderr);
    assert!(!stderr.contains("/flows"), "{stderr}");
}

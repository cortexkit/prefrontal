//! Run config checking and startup against isolated user settings.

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

fn assert_no_settings_backups(root: &Path) {
    for entry in std::fs::read_dir(root).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            assert_no_settings_backups(&path);
        } else if path.file_name().is_some_and(|name| {
            name.to_string_lossy()
                .starts_with("prefrontal.before-managed-settings-")
        }) {
            panic!("startup wrote a settings backup at {}", path.display());
        }
    }
}

#[test]
fn managed_config_startup_never_rewrites_old_settings_files() {
    for old in [
        r#"{"disabled_tools":[/* keep */ "board"],"agent_nodark":{"enabled":true}}"#,
        r#"{"flows":{"install":{"self":"ask"}},"plans":{"apply_at_next_view":false}}"#,
    ] {
        let scratch = prefrontal_test_support::ScratchDir::new("managed-startup-no-conversion");
        let directory = fenced_subc_env_dir(scratch.path(), "XDG_CONFIG_HOME").join("cortexkit");
        std::fs::create_dir_all(&directory).unwrap();
        let path = directory.join("prefrontal.jsonc");
        std::fs::write(&path, old).unwrap();

        let checked = run(scratch.path(), true, true);
        assert!(
            !checked.status.success(),
            "old setting names fail --check-config: {}",
            String::from_utf8_lossy(&checked.stderr)
        );
        assert_eq!(std::fs::read_to_string(&path).unwrap(), old);

        let started = run(scratch.path(), true, false);
        assert!(
            !started.status.success(),
            "the daemon connection file is absent"
        );
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            old,
            "startup must leave a refused settings file as it is"
        );
        assert_no_settings_backups(scratch.path());
    }
}

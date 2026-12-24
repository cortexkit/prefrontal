use crate::persona::role::{derive_resolution_scope, RoleRootInputs};
use prefrontal_test_support::{current_test_exe, fenced_command, ScratchDir};

// The key of stored role history. It must not change on a computer without
// `HOME`, or the history kept there would no longer be found.
#[test]
fn the_key_of_role_history_stays_the_same_without_a_home() {
    const CHILD: &str = "PREFRONTAL_ROLE_HISTORY_SCOPE_TEST";
    if std::env::var_os(CHILD).is_some() {
        assert_eq!(
            derive_resolution_scope(&RoleRootInputs::from_environment(None)),
            "(base, global, none, none)"
        );
        return;
    }

    let scratch = ScratchDir::new("role-history-scope");
    std::fs::create_dir(scratch.path().join("profile")).unwrap();
    let output = fenced_command(current_test_exe().unwrap(), scratch.path())
        .args([
            "--exact",
            "cross_module_tests::role_history_scope::the_key_of_role_history_stays_the_same_without_a_home",
        ])
        .env(CHILD, "1")
        .env("USERPROFILE", scratch.path().join("profile"))
        .env_remove("HOME")
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("1 passed"),
        "{stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

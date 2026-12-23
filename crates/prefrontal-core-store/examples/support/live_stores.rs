use std::path::PathBuf;

/// Canonical paths for the current and historical stores, so symlink aliases
/// to either store are refused.
pub(super) fn paths() -> impl Iterator<Item = PathBuf> {
    let data = PathBuf::from(cortexkit_store_types::resolve_data_home());
    let legacy = std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".local/share"));
    Some(data)
        .filter(|data| data.is_absolute())
        .into_iter()
        .chain(legacy)
        .filter_map(|data| {
            data.join(prefrontal_core::DATA_DIRECTORY)
                .join("store.db")
                .canonicalize()
                .ok()
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn offline_guards_include_sdk_and_legacy_live_store_paths() {
        use prefrontal_test_support::{current_test_exe, fenced_command, ScratchDir};

        const CHILD_ROOT: &str = "PREFRONTAL_LIVE_STORE_TEST_ROOT";
        const CHILD_CASE: &str = "PREFRONTAL_LIVE_STORE_TEST_CASE";
        if let Some(root) = std::env::var_os(CHILD_ROOT).map(PathBuf::from) {
            let case = std::env::var(CHILD_CASE).unwrap();
            let stores: Vec<_> = paths().collect();
            if case == "xdg" {
                let expected = [root.join("data"), root.join("home/.local/share")]
                    .map(|data| store_file(data).canonicalize().unwrap());
                assert_eq!(stores, expected);
            } else {
                assert_eq!(
                    stores,
                    [store_file(root.join("localappdata"))
                        .canonicalize()
                        .unwrap()]
                );
            }
            return;
        }

        let scratch = ScratchDir::new("offline-live-store-paths");
        for dir in ["data", "home/.local/share", "localappdata"] {
            let store = store_file(scratch.path().join(dir));
            std::fs::create_dir_all(store.parent().unwrap()).unwrap();
            std::fs::write(store, "live store fixture").unwrap();
        }
        let cases: &[&str] = if cfg!(windows) {
            &["xdg", "localappdata"]
        } else {
            &["xdg"]
        };
        for &case in cases {
            let mut child = fenced_command(current_test_exe().unwrap(), scratch.path());
            child
                .args([
                    "--exact",
                    "live_stores::tests::offline_guards_include_sdk_and_legacy_live_store_paths",
                ])
                .env(CHILD_ROOT, scratch.path())
                .env(CHILD_CASE, case)
                .env("LOCALAPPDATA", scratch.path().join("localappdata"));
            if case == "localappdata" {
                child.env_remove("XDG_DATA_HOME").env_remove("HOME");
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

    fn store_file(data: PathBuf) -> PathBuf {
        data.join(prefrontal_core::DATA_DIRECTORY).join("store.db")
    }
}

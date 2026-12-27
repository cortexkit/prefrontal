//! The refusal follows the settings that move CortexKit's folders. The functions
//! that locate those folders read the process environment, so each combination of
//! variables runs in a child process.

use super::*;
use prefrontal_test_support::{current_test_exe, fenced_command, fenced_subc_env_dir};
use std::path::absolute;

const TEST: &str =
    "operator_file::tests::moved_folders::keys_are_refused_wherever_settings_put_them";
const CASE: &str = "PREFRONTAL_MOVED_FOLDERS_CASE";
const ROOT: &str = "PREFRONTAL_MOVED_FOLDERS_ROOT";
const MOVABLE: [&str; 4] = [
    "XDG_DATA_HOME",
    "XDG_CONFIG_HOME",
    "XDG_STATE_HOME",
    "XDG_RUNTIME_DIR",
];

/// Create the file if it is missing, then ask for it as a paired phone does.
fn request(path: &Path) -> Result<Value, ManagerOpError> {
    if !path.exists() {
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, b"example").unwrap();
    }
    dispatch(READ, json!({"path": path}), true)
}

fn assert_refused(path: &Path) {
    let error = request(path).expect_err(&format!("{} was readable", path.display()));
    // Other failures share the code, so compare the text as well.
    assert_eq!(
        (error.code, error.message.as_str()),
        ("path_denied", "path is protected"),
        "{}",
        path.display()
    );
}

fn assert_readable(path: &Path) {
    let reply = request(path).unwrap_or_else(|e| panic!("{}: {}", path.display(), e.message));
    assert_eq!(reply["size"], 7, "{}", path.display());
}

fn assert_key_folder(cortexkit: &Path) {
    for secret in [
        "secrets/service",
        "secrets-staging/service",
        "engram-secrets/service",
        "claustrum/store.db",
        "signing/release",
        "run/subc-connection.json",
        "fed-peers/laptop",
        "fed-device-key.json",
        "fed-device-token.json",
        "fed-profile.json",
        "fed-profile.json.backup",
        "FED-PROFILE.JSON.old",
        "callosum/device-key.json",
        "callosum/fed-profile.imported.json",
    ] {
        assert_refused(&cortexkit.join(secret));
    }
    assert_readable(&cortexkit.join("prefrontal/daemon.log"));
}

fn check_in_child(case: &str, root: &Path) {
    let folder = |variable| fenced_subc_env_dir(root, variable);
    let home = folder("HOME");
    let project_file = home.join("projects/garden/plan.md");
    // Windows names the person's folder in `USERPROFILE` and usually sets no `HOME`.
    if case == "no home" && cfg!(unix) {
        let error = request(&project_file).unwrap_err();
        assert_eq!(error.message, "operator home is unavailable");
        return;
    }
    assert_readable(&project_file);
    if case == "home beside the profile" {
        let named = PathBuf::from(std::env::var_os("HOME").unwrap());
        assert_ne!(named, home);
        assert_refused(&named.join(".ssh/id_example"));
    }

    // Files from before a variable was set stay where they were.
    for default in [".local/share", ".config", ".local/state"] {
        assert_key_folder(&home.join(default).join("cortexkit"));
    }
    assert_refused(&home.join(".local/share/opencode/auth.json"));
    assert_refused(&home.join(".ssh/id_example"));
    #[cfg(windows)]
    for variable in ["LOCALAPPDATA", "APPDATA"] {
        assert_key_folder(&folder(variable).join("cortexkit"));
        for secret in ["gnupg/ring", "Microsoft/Protect/key"] {
            assert_refused(&folder(variable).join(secret));
        }
    }

    for variable in ["XDG_DATA_HOME", "XDG_CONFIG_HOME", "XDG_STATE_HOME"] {
        if std::env::var_os(variable).is_some() {
            let moved = match case {
                "relative" => absolute("moved").unwrap(),
                _ => folder(variable),
            };
            assert_key_folder(&moved.join("cortexkit"));
        }
    }
    if std::env::var_os("XDG_DATA_HOME").is_some() && case != "relative" {
        assert_refused(&folder("XDG_DATA_HOME").join("opencode/auth.json"));
    }
    if std::env::var_os("XDG_RUNTIME_DIR").is_some() {
        assert_refused(&folder("XDG_RUNTIME_DIR").join("subc-connection.json"));
        assert_readable(&folder("XDG_RUNTIME_DIR").join("other.json"));
    }
    if let Some(file) = std::env::var_os("SUBC_CONNECTION_FILE") {
        assert_refused(Path::new(&file));
    }
}

#[test]
fn keys_are_refused_wherever_settings_put_them() {
    if let Some(case) = std::env::var_os(CASE) {
        let root = PathBuf::from(std::env::var_os(ROOT).unwrap());
        check_in_child(case.to_str().unwrap(), &root);
        return;
    }
    let mut cases = vec![
        ("none", vec![]),
        ("all", MOVABLE.to_vec()),
        ("no home", MOVABLE.to_vec()),
        ("relative", vec!["XDG_DATA_HOME"]),
        ("connection file", vec![]),
    ];
    cases.extend(MOVABLE.map(|variable| (variable, vec![variable])));
    if cfg!(windows) {
        cases.push(("home beside the profile", vec![]));
    }
    for (case, kept) in cases {
        let scratch = ScratchDir::new("operator-file-moved-folders");
        let mut child = fenced_command(current_test_exe().unwrap(), scratch.path());
        child
            .args(["--exact", TEST])
            .current_dir(scratch.path())
            .env(ROOT, scratch.path())
            .env(CASE, case);
        for variable in MOVABLE {
            if !kept.contains(&variable) {
                child.env_remove(variable);
            }
        }
        match case {
            "no home" => {
                child.env_remove("HOME");
            }
            "home beside the profile" => {
                child.env("HOME", scratch.path().join("shell-home"));
            }
            "relative" => {
                child.env("XDG_DATA_HOME", "moved");
            }
            "connection file" => {
                child.env("SUBC_CONNECTION_FILE", scratch.path().join("daemon.json"));
            }
            _ => {}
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

#[test]
fn keys_are_refused_in_the_storage_folder_the_daemon_configured() {
    let (scratch, home, _) = fixture();
    let cortexkit = scratch.path().join("moved/cortexkit");
    let vault = cortexkit.join("claustrum/store.db");
    let log = cortexkit.join("prefrontal/daemon.log");
    for file in [&vault, &log] {
        fs::create_dir_all(file.parent().unwrap()).unwrap();
        fs::write(file, b"example").unwrap();
    }
    let descriptor = prefrontal_core_store::dev_descriptor(
        prefrontal_core::MODULE_ID,
        cortexkit.join("prefrontal/store.db").to_string_lossy(),
    );
    crate::data_folder::open_cut_release(&descriptor, "0.1.3").unwrap();
    assert_eq!(
        read(&vault, &home, 0, PAGE_BYTES, None).unwrap_err().code,
        "path_denied"
    );
    assert!(read(&log, &home, 0, PAGE_BYTES, None).is_ok());
}

#[test]
fn another_name_of_a_protected_file_or_folder_is_refused() {
    let (scratch, home, visible) = fixture();
    let settings = home.join(".config/cortexkit");
    let key = settings.join("fed-device-key.json");
    let secret = home.join(".ssh/id_example");
    for file in [&key, &secret] {
        fs::create_dir_all(file.parent().unwrap()).unwrap();
        fs::write(file, b"example").unwrap();
    }
    let hard_link = scratch.path().join("copy.json");
    fs::hard_link(&key, &hard_link).unwrap();
    let mut spellings = vec![hard_link, home.join(".ssh/../.ssh/id_example")];

    #[cfg(unix)]
    {
        let link = scratch.path().join("link");
        std::os::unix::fs::symlink(home.join(".ssh"), &link).unwrap();
        spellings.push(link.join("id_example"));
    }
    // Both systems open a folder under any upper- or lower-case spelling. The
    // check keeps the test valid on a volume that was formatted otherwise.
    #[cfg(any(windows, target_os = "macos"))]
    if home.join(".SSH/ID_EXAMPLE").exists() {
        spellings.push(home.join(".SSH/ID_EXAMPLE"));
        spellings.push(settings.join("FED-DEVICE-KEY.JSON"));
        spellings.push(home.join(".Config/CORTEXKIT/Fed-Device-Key.json"));
    }
    // macOS mounts the user's volume a second time below this folder.
    #[cfg(target_os = "macos")]
    {
        let secret = secret.canonicalize().unwrap();
        let second = Path::new("/System/Volumes/Data").join(secret.strip_prefix("/").unwrap());
        if second.exists() {
            spellings.push(second);
        }
    }
    #[cfg(windows)]
    {
        let pem = scratch.path().join("example.pem");
        fs::write(&pem, b"example").unwrap();
        for file in [&key, &pem] {
            let mut stream = file.clone().into_os_string();
            stream.push("::$DATA");
            spellings.push(stream.into());
        }
    }
    for spelling in spellings {
        assert_eq!(
            read(&spelling, &home, 0, PAGE_BYTES, None)
                .expect_err(&format!("{} was readable", spelling.display()))
                .code,
            "path_denied",
            "{}",
            spelling.display()
        );
    }
    assert!(read(&visible, &home, 0, PAGE_BYTES, None).is_ok());
}

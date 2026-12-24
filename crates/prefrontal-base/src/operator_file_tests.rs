use super::*;
use super::{OP_READ as READ, OP_STATUS as STATUS};
use prefrontal_test_support::ScratchDir;

#[path = "operator_dir_list_tests.rs"]
mod dir_list;
#[path = "operator_file_moved_folders_tests.rs"]
mod moved_folders;
#[path = "operator_file_range_tests.rs"]
mod read_range;

// Each check resolves the protected paths again, because the tests create them
// between two checks of the same home.
fn checked_path(path: &Path, home: &Path) -> Result<PathBuf, ManagerOpError> {
    super::checked_path(path, &Denylist::snapshot(home)?)
}

fn read(
    path: &Path,
    home: &Path,
    offset: u64,
    max_bytes: u64,
    unchanged: Option<&str>,
) -> Result<Value, ManagerOpError> {
    super::read(
        path,
        &Denylist::snapshot(home)?,
        offset,
        max_bytes,
        unchanged,
    )
}

fn status(path: &Path, home: &Path) -> Result<Value, ManagerOpError> {
    super::status(path, &Denylist::snapshot(home)?)
}

fn fixture() -> (ScratchDir, PathBuf, PathBuf) {
    let scratch = ScratchDir::new("operator-file-unit");
    let home = scratch.path().join("home");
    fs::create_dir_all(&home).unwrap();
    let file = scratch.path().join("visible.txt");
    fs::write(&file, b"abc").unwrap();
    (scratch, home, file)
}

#[test]
fn operator_file_denylist_resolves_symlinks_and_missing_children() {
    let (_scratch, home, file) = fixture();
    let secrets = [
        ".local/share/cortexkit/secrets/secret",
        ".local/share/cortexkit/secrets-staging/secret",
        ".local/share/cortexkit/engram-secrets/secret",
        ".local/share/cortexkit/claustrum/secret",
        ".local/share/cortexkit/signing/secret",
        ".local/share/cortexkit/run/secret",
        ".local/share/cortexkit/fed-peers/secret",
        ".local/share/cortexkit/callosum/device-key.json",
        ".local/share/cortexkit/callosum/fed-profile.imported.json",
        ".config/cortexkit/fed-device-key.json",
        ".config/cortexkit/fed-device-token.json",
        ".config/cortexkit/fed-profile.json",
        ".config/cortexkit/fed-profile.json.backup",
        ".local/share/opencode/auth.json",
        ".ssh/secret",
        ".gnupg/secret",
        "Library/Keychains/secret",
        "private.p8",
        "private.pem",
        "private.key",
        "private.PEM",
    ];
    for rule in secrets {
        let secret = home.join(rule);
        fs::create_dir_all(secret.parent().unwrap()).unwrap();
        fs::write(&secret, b"never export").unwrap();
        for method in [STATUS, READ] {
            let params = if method == STATUS {
                json!({"paths": [secret]})
            } else {
                json!({"path": secret})
            };
            let reply = dispatch_at_home(method, params, &home);
            if method == READ {
                assert_eq!(reply.unwrap_err().code, "path_denied", "{rule}");
            } else {
                assert_eq!(
                    reply.unwrap()["entries"][0]["error"]["code"],
                    "path_denied",
                    "{rule}"
                );
            }
        }
        #[cfg(unix)]
        {
            let alias = _scratch.path().join("alias");
            std::os::unix::fs::symlink(&secret, &alias).unwrap();
            assert_eq!(
                checked_path(&alias, &home).unwrap_err().code,
                "path_denied",
                "{rule}"
            );
            fs::remove_file(alias).unwrap();
        }
    }
    #[cfg(unix)]
    {
        let alias = _scratch.path().join("ssh-directory");
        std::os::unix::fs::symlink(home.join(".ssh"), &alias).unwrap();
        assert_eq!(
            checked_path(&alias.join("missing"), &home)
                .unwrap_err()
                .code,
            "path_denied"
        );
        let dangling = _scratch.path().join("dangling-ssh-link");
        std::os::unix::fs::symlink(home.join(".ssh/missing"), &dangling).unwrap();
        assert_eq!(
            checked_path(&dangling, &home).unwrap_err().code,
            "path_denied"
        );
        let normal = _scratch.path().join("ordinary-alias");
        std::os::unix::fs::symlink(&file, &normal).unwrap();
        assert!(read(&normal, &home, 0, PAGE_BYTES, None).is_ok());
        let alias = _scratch.path().join("harmless.pem");
        std::os::unix::fs::symlink(&file, &alias).unwrap();
        assert_eq!(checked_path(&alias, &home).unwrap_err().code, "path_denied");
        let alias = _scratch.path().join("directory");
        std::os::unix::fs::symlink(&home, &alias).unwrap();
        assert_eq!(
            read(&alias, &home, 0, PAGE_BYTES, None).unwrap_err().code,
            "not_a_regular_file"
        );
    }
    for allowed in [
        ".local/share/cortexkit/secrets-other/log.txt",
        ".local/share/cortexkit/logs/core.log",
        ".local/share/cortexkit/stores/copy.sqlite",
        ".ssh-backup/public.txt",
        ".config/cortexkit/not-fed-profile.json",
    ] {
        let allowed = home.join(allowed);
        fs::create_dir_all(allowed.parent().unwrap()).unwrap();
        fs::write(&allowed, b"visible").unwrap();
        assert!(read(&allowed, &home, 0, PAGE_BYTES, None).is_ok());
    }
    assert!(read(&file, &home, 0, PAGE_BYTES, None).is_ok());
}

#[test]
fn operator_file_batch_and_params_are_strict_except_phone_ambient_keys() {
    let (_scratch, home, file) = fixture();
    for method in [STATUS, READ] {
        let mut params = if method == STATUS {
            json!({"paths": [file]})
        } else {
            json!({"path": file})
        };
        for key in ["harness", "session", "sessionId", "callerDirectory"] {
            params[key] = json!("untrusted ambient value");
        }
        assert!(dispatch_at_home(method, params.clone(), &home).is_ok());
        for key in [
            "max_bytes",
            "if_unchanged_sha256",
            "__operator_route",
            "operator",
            "unexpected",
        ] {
            params[key] = json!(true);
            let error = dispatch_at_home(method, params.clone(), &home).unwrap_err();
            assert_eq!(error.code, "invalid_params");
            assert!(error.message.contains(key));
            params.as_object_mut().unwrap().remove(key);
        }
    }
    for paths in [vec![], vec![json!(file); 33]] {
        assert_eq!(
            dispatch_at_home(STATUS, json!({"paths": paths}), &home)
                .unwrap_err()
                .code,
            "invalid_params"
        );
    }
    let reply =
        dispatch_at_home(STATUS, json!({"paths": [file, null, "relative"]}), &home).unwrap();
    assert_eq!(reply["entries"][0]["status"], "exists");
    assert_eq!(reply["entries"][1]["error"]["code"], "path_denied");
    assert_eq!(reply["entries"][2]["error"]["code"], "path_not_absolute");
    for key in ["offset", "maxBytes"] {
        for invalid in [json!(-1), json!(1.5), json!("1"), Value::Null] {
            let mut params = json!({"path": file});
            params[key] = invalid;
            assert_eq!(
                dispatch_at_home(READ, params, &home).unwrap_err().code,
                "range_invalid"
            );
        }
    }
    assert!(dispatch_at_home(STATUS, json!({"paths": vec![file; 32]}), &home).is_ok());
}

#[test]
fn operator_file_hash_pages_and_size_boundary() {
    let (_scratch, home, file) = fixture();
    let reply = read(&file, &home, 0, PAGE_BYTES, None).unwrap();
    assert_eq!(
        reply["sha256"],
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
    assert_eq!(reply["bytesB64"], "YWJj");
    assert_eq!(reply["nextOffset"], 3);
    assert_eq!(reply["eof"], true);
    let reply = read(&file, &home, 3, PAGE_BYTES, None).unwrap();
    assert_eq!(reply["bytesB64"], "");
    assert_eq!(reply["eof"], true);
    let reply = read(&file, &home, 0, 0, None).unwrap();
    assert_eq!(reply["nextOffset"], 0);
    assert_eq!(reply["eof"], false);
    File::options()
        .write(true)
        .open(&file)
        .unwrap()
        .set_len(FILE_BYTES)
        .unwrap();
    assert!(read(&file, &home, FILE_BYTES, 0, None).is_ok());
    File::options()
        .write(true)
        .open(&file)
        .unwrap()
        .set_len(FILE_BYTES + 1)
        .unwrap();
    assert_eq!(
        read(&file, &home, 0, 0, None).unwrap_err().code,
        "file_too_large"
    );
    assert_eq!(status(&file, &home).unwrap()["status"], "exists");
}

#[cfg(unix)] // Exercises Unix byte-string filenames and FIFOs.
#[test]
fn operator_file_non_utf8_and_special_files_are_refused_without_blocking() {
    use std::os::unix::ffi::OsStringExt;
    let (scratch, home, _file) = fixture();
    let invalid = scratch
        .path()
        .join(std::ffi::OsString::from_vec(vec![0xff]));
    match fs::write(&invalid, b"private") {
        Ok(()) => {
            assert_eq!(
                checked_path(&invalid, &home).unwrap_err().code,
                "path_denied"
            );
            let alias = scratch.path().join("utf8-link");
            std::os::unix::fs::symlink(&invalid, &alias).unwrap();
            let reply = dispatch_at_home(STATUS, json!({"paths": [alias]}), &home).unwrap();
            assert_eq!(reply["entries"][0]["error"]["code"], "path_denied");
            assert_eq!(
                read(&alias, &home, 0, PAGE_BYTES, None).unwrap_err().code,
                "path_denied"
            );
        }
        Err(error) if error.raw_os_error() == Some(libc::EILSEQ) => {
            eprintln!(
                "skipped non-UTF-8 filename case: the scratch filesystem requires UTF-8 names"
            );
        }
        Err(error) => panic!("create non-UTF-8 name: {error}"),
    }
    let reply = dispatch_at_home(STATUS, json!({"paths": [scratch.path()]}), &home).unwrap();
    assert_eq!(reply["entries"][0]["status"], "not_a_regular_file");
    let fifo = scratch.path().join("fifo");
    let path = std::ffi::CString::new(fifo.to_str().unwrap()).unwrap();
    assert_eq!(unsafe { libc::mkfifo(path.as_ptr(), 0o600) }, 0);
    let link = scratch.path().join("fifo-link");
    std::os::unix::fs::symlink(fifo, &link).unwrap();
    assert_eq!(
        read(&link, &home, 0, PAGE_BYTES, None).unwrap_err().code,
        "not_a_regular_file"
    );
}

#[test]
fn operator_file_status_preserves_pre_epoch_mtime() {
    let (_scratch, home, file) = fixture();
    fs::OpenOptions::new()
        .write(true)
        .open(&file)
        .unwrap()
        .set_times(
            fs::FileTimes::new().set_modified(UNIX_EPOCH - std::time::Duration::from_millis(1000)),
        )
        .unwrap();
    assert_eq!(
        status(&file, &home).unwrap(),
        json!({"status": "exists", "size": 3, "mtimeMs": -1000})
    );
}

#[cfg(unix)]
#[test]
fn operator_file_second_page_reuses_digest_without_rehashing() {
    let (_scratch, home, file) = fixture();
    let content = vec![b'x'; PAGE_BYTES as usize + 13];
    fs::write(&file, &content).unwrap();
    let before = HASH_RUNS.with(|runs| runs.get());
    let first = read(&file, &home, 0, PAGE_BYTES, None).unwrap();
    assert_eq!(HASH_RUNS.with(|runs| runs.get()), before + 1);
    let second = read(&file, &home, PAGE_BYTES, PAGE_BYTES, None).unwrap();
    assert_eq!(HASH_RUNS.with(|runs| runs.get()), before + 1);
    assert_eq!(second["sha256"], first["sha256"]);
    assert_eq!(
        second["bytesB64"],
        base64::engine::general_purpose::STANDARD.encode(&content[PAGE_BYTES as usize..])
    );
    assert_eq!(second["eof"], true);
    let unchanged = read(&file, &home, 0, PAGE_BYTES, first["sha256"].as_str()).unwrap();
    assert_eq!(HASH_RUNS.with(|runs| runs.get()), before + 1);
    assert_eq!(
        unchanged,
        json!({"unchanged": true, "size": content.len(), "sha256": first["sha256"]})
    );
}

#[cfg(unix)]
#[test]
fn operator_file_ctime_change_rehashes_with_same_size_and_mtime() {
    use std::os::unix::fs::MetadataExt;
    let (_scratch, home, file) = fixture();
    let original = fs::metadata(&file).unwrap();
    let before = HASH_RUNS.with(|runs| runs.get());
    let first = read(&file, &home, 0, PAGE_BYTES, None).unwrap();
    assert_eq!(HASH_RUNS.with(|runs| runs.get()), before + 1);
    let mut edited = original.clone();
    // Some filesystems coalesce nearby timestamp updates. Build the fixture with
    // a genuinely different ctime, without assuming the next write advances it.
    for _ in 0..1024 {
        fs::write(&file, b"xyz").unwrap();
        File::open(&file)
            .unwrap()
            .set_times(fs::FileTimes::new().set_modified(original.modified().unwrap()))
            .unwrap();
        edited = fs::metadata(&file).unwrap();
        if (edited.ctime(), edited.ctime_nsec()) != (original.ctime(), original.ctime_nsec()) {
            break;
        }
    }
    assert_eq!(
        (edited.dev(), edited.ino(), edited.len()),
        (original.dev(), original.ino(), original.len())
    );
    assert_eq!(
        (edited.mtime(), edited.mtime_nsec()),
        (original.mtime(), original.mtime_nsec())
    );
    assert_ne!(
        (edited.ctime(), edited.ctime_nsec()),
        (original.ctime(), original.ctime_nsec())
    );
    let second = read(&file, &home, 0, PAGE_BYTES, first["sha256"].as_str()).unwrap();
    assert_eq!(HASH_RUNS.with(|runs| runs.get()), before + 2);
    assert_eq!(second["bytesB64"], "eHl6");
    assert_ne!(second["sha256"], first["sha256"]);
    assert_eq!(second["sha256"], format!("{:x}", Sha256::digest(b"xyz")));
}

#[cfg(unix)]
#[test]
fn operator_file_digest_cache_is_bounded_and_evicts_least_recently_used() {
    let (_scratch, _home, file) = fixture();
    let mut key = DigestKey::new(&file, &fs::metadata(&file).unwrap()).unwrap();
    let mut cache = DigestCache::default();
    let mut keys = Vec::new();
    for index in 0..DIGEST_CACHE_ENTRIES {
        key.resolved_path = PathBuf::from(format!("/cache-entry-{index}"));
        keys.push(key.clone());
        cache.insert(key.clone(), index.to_string());
    }
    assert_eq!(cache.entries.len(), 64);
    assert_eq!(cache.get(&keys[0]).as_deref(), Some("0"));
    key.resolved_path = PathBuf::from("/new-cache-entry");
    cache.insert(key.clone(), "new".into());
    assert_eq!(cache.entries.len(), 64);
    assert!(cache.get(&keys[1]).is_none());
    assert_eq!(cache.get(&keys[0]).as_deref(), Some("0"));
    key.ctime.1 += 1;
    cache.insert(key.clone(), "edited".into());
    assert_eq!(cache.entries.len(), 64);
    assert_eq!(cache.get(&key).as_deref(), Some("edited"));
}

#[cfg(windows)]
#[test]
fn a_path_on_another_computer_is_refused_before_it_is_opened() {
    let scratch = ScratchDir::new("operator-file-other-computer");
    let denylist = Denylist::snapshot(scratch.path()).unwrap();
    // `server.invalid` never exists, so a lookup would fail with another message.
    for path in [
        r"\\server.invalid\share\a.txt",
        r"//server.invalid/share/a.txt",
        r"\\?\UNC\server.invalid\share\a.txt",
        r"\\.\pipe\example",
    ] {
        let path = Path::new(path);
        for refused in [
            super::status(path, &denylist).unwrap_err(),
            list_directory(path, &denylist, 10).unwrap_err(),
            super::read(path, &denylist, 0, 1, None).unwrap_err(),
        ] {
            assert_eq!(refused.code, "path_denied", "{}", path.display());
            assert!(
                refused.message.contains("another computer"),
                "{}",
                path.display()
            );
        }
    }
    for path in [
        r"C:\a.txt",
        "C:/a.txt",
        r"\\?\C:\a.txt",
        r"\\wsl$\Ubuntu\a.txt",
    ] {
        assert!(on_this_computer(Path::new(path)), "{path}");
    }

    std::fs::write(scratch.path().join("a.txt"), b"a").unwrap();
    let listed = list_directory(scratch.path(), &denylist, 10).unwrap();
    assert!(!listed["path"].as_str().unwrap().starts_with(r"\\?\"));
}

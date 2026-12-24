use super::*;

const METHOD: &str = "operator.dir_list";

fn listing(params: Value, home: &Path) -> Result<Value, ManagerOpError> {
    dispatch_at_home(METHOD, params, home)
}

#[test]
fn operator_file_dir_list_filters_sorts_and_reports_metadata() {
    let (_scratch, home, _) = fixture();
    let folder = home.join("Library");
    let subfolder = folder.join("z-folder");
    fs::create_dir_all(&subfolder).unwrap();
    fs::create_dir(folder.join("B-folder")).unwrap();
    fs::create_dir(folder.join("Keychains")).unwrap();
    fs::create_dir(folder.join(".hidden-folder")).unwrap();
    fs::write(subfolder.join("nested.txt"), b"not listed").unwrap();
    for (name, data) in [
        ("Z.txt", "abc"),
        ("a.txt", "a"),
        (".hidden.txt", "hidden"),
        ("blocked.PEM", "denied"),
    ] {
        fs::write(folder.join(name), data).unwrap();
    }
    for name in ["B-folder", "z-folder", "Z.txt", "a.txt"] {
        prefrontal_test_support::set_fixture_modified(
            &folder.join(name),
            UNIX_EPOCH + std::time::Duration::from_millis(1_700_000_000_123),
        )
        .unwrap();
    }
    let reply = listing(json!({"path": folder}), &home).unwrap();
    assert_eq!(
        reply,
        json!({
            "path": prefrontal_process::strip_windows_verbatim_prefix(
                &fs::canonicalize(&folder).unwrap()
            ),
            "entries": [
                {"name": "B-folder", "kind": "folder", "modifiedMs": 1_700_000_000_123_i64},
                {"name": "z-folder", "kind": "folder", "modifiedMs": 1_700_000_000_123_i64},
                {"name": "a.txt", "kind": "file", "size": 1, "modifiedMs": 1_700_000_000_123_i64},
                {"name": "Z.txt", "kind": "file", "size": 3, "modifiedMs": 1_700_000_000_123_i64},
            ],
            "total": 4,
            "truncated": false,
        })
    );
    let truncated = listing(json!({"path": folder, "limit": 2}), &home).unwrap();
    assert_eq!(truncated["total"], 4);
    assert_eq!(truncated["truncated"], true);
    assert_eq!(
        truncated["entries"].as_array().unwrap(),
        &reply["entries"].as_array().unwrap()[..2]
    );
}

#[cfg(unix)]
#[test]
fn operator_file_dir_list_resolves_symlinks_and_excludes_special_files() {
    use std::os::unix::{ffi::OsStringExt, fs::symlink};

    let (scratch, home, file) = fixture();
    let source = scratch.path().join("listing");
    let request = scratch.path().join("request-alias");
    let protected = home.join(".ssh");
    fs::create_dir(&source).unwrap();
    fs::create_dir(&protected).unwrap();
    symlink(&source, &request).unwrap();
    symlink(&file, source.join("file-alias")).unwrap();
    symlink(&home, source.join("folder-alias")).unwrap();
    symlink(&protected, source.join("protected-alias")).unwrap();
    symlink(scratch.path().join("missing"), source.join("broken")).unwrap();
    symlink(&file, source.join("denied-alias.key")).unwrap();
    let fifo = source.join("fifo");
    let c_path = std::ffi::CString::new(fifo.to_str().unwrap()).unwrap();
    assert_eq!(unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) }, 0);
    symlink(fifo, source.join("fifo-alias")).unwrap();
    let non_utf8 = source.join(std::ffi::OsString::from_vec(vec![0xff]));
    match fs::create_dir(&non_utf8) {
        Ok(()) => {
            let alias = source.join("non-utf8-target");
            symlink(&non_utf8, &alias).unwrap();
            assert_eq!(
                listing(json!({"path": alias}), &home).unwrap_err().code,
                "path_denied"
            );
        }
        Err(error) if error.raw_os_error() == Some(libc::EILSEQ) => {}
        Err(error) => panic!("create non-UTF-8 name: {error}"),
    }
    for target in [&file, &home] {
        prefrontal_test_support::set_fixture_modified(
            target,
            UNIX_EPOCH - std::time::Duration::from_secs(2),
        )
        .unwrap();
    }
    assert_eq!(
        listing(json!({"path": request}), &home).unwrap(),
        json!({
            "path": fs::canonicalize(source).unwrap(),
            "entries": [
                {"name": "folder-alias", "kind": "folder", "modifiedMs": -2000},
                {"name": "file-alias", "kind": "file", "size": 3, "modifiedMs": -2000},
            ],
            "total": 2,
            "truncated": false,
        })
    );
}

#[test]
fn operator_file_dir_list_breaks_ascii_case_ties_by_exact_name() {
    let (_scratch, home, _) = fixture();
    fs::write(home.join("alpha"), b"").unwrap();
    let upper = home.join("ALPHA");
    if upper.exists() {
        eprintln!("skipped case tie: the scratch filesystem is case-insensitive");
        return;
    }
    fs::write(upper, b"").unwrap();
    let reply = listing(json!({"path": home}), &home).unwrap();
    assert_eq!(reply["entries"][0]["name"], "ALPHA");
    assert_eq!(reply["entries"][1]["name"], "alpha");
}

#[test]
fn operator_file_dir_list_default_limit_is_500() {
    let (_scratch, home, _) = fixture();
    for i in 0..501 {
        fs::write(home.join(format!("entry-{i:03}")), b"").unwrap();
    }
    let reply = listing(json!({"path": home}), &home).unwrap();
    assert_eq!(reply["total"], 501);
    assert_eq!(reply["truncated"], true);
    assert_eq!(reply["entries"].as_array().unwrap().len(), 500);
    assert_eq!(reply["entries"][499]["name"], "entry-499");
    assert_eq!(
        listing(json!({"path": home, "limit": 500}), &home).unwrap(),
        reply
    );
}

#[test]
fn operator_file_dir_list_refusals() {
    let (_scratch, home, file) = fixture();
    let protected = home.join(".ssh");
    fs::create_dir(&protected).unwrap();
    for (params, code) in [
        (json!({"path": file}), "not_a_folder"),
        (json!({"path": file.join("child")}), "file_missing"),
        (json!({"path": home.join("missing")}), "file_missing"),
        (json!({"path": protected}), "path_denied"),
        (json!({"path": null}), "path_denied"),
        (json!({"path": "relative"}), "path_not_absolute"),
        (json!({"path": home, "extra": true}), "invalid_params"),
    ] {
        assert_eq!(
            listing(params.clone(), &home).unwrap_err().code,
            code,
            "{params}"
        );
    }
    for limit in [
        json!(-1),
        json!(0),
        json!(501),
        json!(1.0),
        json!("1"),
        json!(true),
        Value::Null,
    ] {
        assert_eq!(
            listing(json!({"path": home, "limit": limit}), &home)
                .unwrap_err()
                .code,
            "invalid_params",
            "{limit}"
        );
    }
    assert!(listing(
        json!({"path": home, "callerDirectory": "/unused", "limit": 1}),
        &home
    )
    .is_ok());
    assert_eq!(
        dispatch(METHOD, json!({"path": home}), false)
            .unwrap_err()
            .code,
        "caller_not_phone",
    );
}

use super::*;

#[test]
fn operator_file_dir_list_vectors_match_phone_route_dispatch() {
    let root =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/operator-dir-list-v1");
    let update = std::env::var_os("UPDATE_OPERATOR_DIR_LIST_VECTORS").is_some();
    let scratch = prefrontal_test_support::ScratchDir::new("operator-dir-list-vectors");
    let listing = scratch.path().join("field-notes");
    fs::create_dir(&listing).unwrap();
    for name in ["archive", "Drafts"] {
        fs::create_dir(listing.join(name)).unwrap();
    }
    for (name, data) in [
        ("alpha.txt", "abc"),
        ("Zebra.txt", "zebra"),
        (".scratch", "hidden"),
        ("discard.pem", "synthetic"),
    ] {
        fs::write(listing.join(name), data).unwrap();
    }
    for name in ["archive", "Drafts", "alpha.txt", "Zebra.txt"] {
        prefrontal_test_support::set_fixture_modified(
            &listing.join(name),
            UNIX_EPOCH + Duration::from_millis(1_700_000_000_123),
        )
        .unwrap();
    }

    let route = phone_route();
    let mut vectors = BTreeMap::new();
    let request_root = prefrontal_process::strip_windows_verbatim_prefix(scratch.path());
    let folder = "$FIXTURE_ROOT/field-notes";
    let mut capture = |name, template: Value, caller, expected_error: Option<&str>| {
        let mut params = template.clone();
        if let Some(path) = template["path"]
            .as_str()
            .and_then(|path| path.strip_prefix("$FIXTURE_ROOT/"))
        {
            params["path"] = json!(request_root.join(path));
        }
        let mut envelope = served(caller, DIR_LIST, params);
        if let Some(code) = expected_error {
            assert_eq!(envelope["error"]["code"], code, "{name}");
        } else {
            let result = &mut envelope["result"];
            let resolved = fs::canonicalize(&listing).unwrap();
            let resolved = prefrontal_process::strip_windows_verbatim_prefix(&resolved);
            assert_eq!(result["path"], json!(resolved));
            assert_eq!(result["total"], 4);
            // Replace the machine-specific prefix only after checking the returned path.
            result["path"] = json!(folder);
        }
        let reply = serde_json::to_string(&envelope).unwrap();
        let route = caller.map(|r| {
            json!({
                "harness": r.harness, "operator": r.fed_operator,
                "principal": r.principal, "session": r.session,
            })
        });
        let vector = json!({"request": {"method": DIR_LIST, "params": template, "route": route}, "reply": reply});
        vectors.insert(
            name,
            format!("{}\n", serde_json::to_string_pretty(&vector).unwrap()),
        );
    };
    capture("list-normal", json!({"path": folder}), Some(&route), None);
    capture(
        "list-truncated",
        json!({"path": folder, "limit": 1}),
        Some(&route),
        None,
    );
    capture(
        "refusal-caller-not-phone",
        json!({"path": folder}),
        None,
        Some("caller_not_phone"),
    );
    for (name, params, code) in [
        (
            "refusal-file-missing",
            json!({"path": "$FIXTURE_ROOT/missing"}),
            "file_missing",
        ),
        (
            "refusal-missing-under-file",
            json!({"path": "$FIXTURE_ROOT/field-notes/alpha.txt/child"}),
            "file_missing",
        ),
        (
            "refusal-not-a-folder",
            json!({"path": "$FIXTURE_ROOT/field-notes/alpha.txt"}),
            "not_a_folder",
        ),
        (
            "refusal-path-denied",
            json!({"path": "$FIXTURE_ROOT/field-notes/discard.pem"}),
            "path_denied",
        ),
        (
            "refusal-path-not-absolute",
            json!({"path": "field-notes"}),
            "path_not_absolute",
        ),
        (
            "refusal-invalid-limit",
            json!({"path": folder, "limit": 501}),
            "invalid_params",
        ),
        (
            "refusal-unknown-field",
            json!({"path": folder, "unexpected": true}),
            "invalid_params",
        ),
    ] {
        capture(name, params, Some(&route), Some(code));
    }

    let mut sums = String::new();
    for (name, text) in vectors {
        let path = root.join(format!("{name}.json"));
        if update {
            fs::write(&path, &text).unwrap();
        }
        assert_eq!(
            fs::read_to_string(path).unwrap(),
            text,
            "directory listing vector {name} drifted"
        );
        sums.push_str(&format!(
            "{:x}  {name}.json\n",
            Sha256::digest(text.as_bytes())
        ));
    }
    let path = root.join("SHA256SUMS");
    if update {
        fs::write(&path, &sums).unwrap();
    }
    assert_eq!(fs::read_to_string(path).unwrap(), sums);
}

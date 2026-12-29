use std::{fs, path::Path};

use prefrontal_core_module::{manager_runtime::ManagerRuntime, persona_authoring::PUBLISH_PREPARE};

use super::*;

fn release(key: &str, digest: &Value) -> Value {
    json!({"request_key":key,"digest":digest,"scope":"fixture","license":"MIT",
        "source":"https://example.test/persona-release"})
}

fn save(manager: &ManagerRuntime, body: Value) -> Value {
    manager.dispatch_persona_authoring(SAVE, body).unwrap()["digest"].clone()
}

fn reads_causes(mut params: Value) -> Value {
    params["clientFeatures"] = json!(["causes/v1"]);
    params
}

async fn refused(
    capture: &mut Capture,
    case: &'static str,
    params: Value,
    code: &str,
    detail: Value,
) {
    let reply = capture.call(case, PUBLISH_PREPARE, params).await;
    error(&reply, code);
    assert_eq!(reply["detail"], detail, "{case}: {reply}");
}

#[tokio::test]
async fn persona_publish_samples_match_real_handlers() {
    let (handler, root) = crate::bind_identity_tests::initialized_handler_at();
    let state = handler.state().unwrap();
    let manager = &state.manager;
    let (mut capture, unstamped) = capture_routes(&handler).await;
    let first = save(
        manager,
        create("release-seed", "triage", "Triage prompt.\n"),
    );
    let params = release("release-first", &first);
    let untrusted = capture
        .on(unstamped, "untrusted", PUBLISH_PREPARE, params.clone())
        .await;
    error(&untrusted, "caller_not_admitted");
    let prepared = capture
        .on(capture.phone, "first", PUBLISH_PREPARE, params.clone())
        .await["result"]
        .clone();
    assert_eq!(prepared["preview"]["version"], "1.0.0");
    assert_eq!(prepared["preview"]["title"], "Triage");
    let folder = Path::new(prepared["path"].as_str().unwrap());
    assert_eq!(
        folder,
        root.join("persona-releases/fixture/persona-triage/1.0.0")
    );
    let package = folder.join("persona-triage");
    assert_eq!(fs::read_dir(folder).unwrap().count(), 1);
    assert_eq!(fs::read_dir(&package).unwrap().count(), 2);
    assert_eq!(
        fs::read(package.join("PROMPT.md")).unwrap(),
        b"Triage prompt.\n"
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&fs::read(package.join("ck.json")).unwrap()).unwrap(),
        prepared["preview"]
    );
    if let Some(output) = std::env::var_os("PERSONA_PUBLISH_FOLDER_OUTPUT") {
        let output = Path::new(&output);
        let copied_version = output.join(folder.file_name().unwrap());
        let copied_package = copied_version.join(package.file_name().unwrap());
        fs::create_dir_all(output).unwrap();
        fs::create_dir(&copied_version).unwrap();
        fs::create_dir(&copied_package).unwrap();
        for file in ["ck.json", "PROMPT.md"] {
            fs::copy(package.join(file), copied_package.join(file)).unwrap();
        }
        // Preserve the handler's reply path rather than substituting the copy's path.
        fs::write(
            output.join("result.json"),
            format!("{}\n", serde_json::to_string_pretty(&prepared).unwrap()),
        )
        .unwrap();
    }
    assert_eq!(
        capture
            .call("replay", PUBLISH_PREPARE, params.clone())
            .await["result"],
        prepared
    );

    let mut changed_key = params.clone();
    changed_key["version"] = json!("1.0.0");
    refused(
        &mut capture,
        "key-conflict",
        changed_key,
        "request_key_conflict",
        Value::Null,
    )
    .await;
    let mut unchanged = release("unchanged", &first);
    unchanged["version"] = json!("1.0.0");
    refused(
        &mut capture,
        "unchanged",
        unchanged.clone(),
        "release_unchanged",
        Value::Null,
    )
    .await;
    refused(
        &mut capture,
        "unchanged-app-reads-causes",
        reads_causes(unchanged),
        "release_unchanged",
        json!({"causes":[{"code":"release_without_changes", "group":"input", "started":"no"}]}),
    )
    .await;

    let read = manager
        .dispatch_persona_authoring(READ, json!({"digest":first}))
        .unwrap();
    let second = save(manager, edit("release-edit", &read, "Triage again.\n"));
    let mut stale = release("stale", &second);
    stale["version"] = json!("1.0.0");
    refused(
        &mut capture,
        "version-exists",
        stale,
        "release_version_exists",
        json!({"name":"@fixture/persona-triage","version":"1.0.0"}),
    )
    .await;

    let held = manager
        .hold_persona_release_for_test(&release("open-intent", &second))
        .unwrap();
    refused(
        &mut capture,
        "in-progress",
        release("different-key", &second),
        "release_in_progress",
        json!({"name":"@fixture/persona-triage"}),
    )
    .await;
    drop(held);
    let patch = capture
        .call("patch", PUBLISH_PREPARE, release("different-key", &second))
        .await;
    assert_eq!(patch["result"]["preview"]["version"], "1.0.1", "{patch}");
    assert!(root
        .join("persona-releases/fixture/persona-triage/1.0.1/persona-triage/PROMPT.md")
        .is_file());

    collect_invalid(&mut capture, manager, &state.store, &root, &second).await;
    collect_catalog(&mut capture, manager, &root).await;
    collect_changes(&mut capture, manager, &second).await;
    let releases = std::path::absolute(root).unwrap().join("persona-releases");
    // Check where each release was prepared before writing its example path.
    for (case, name, version) in [
        ("first", "fixture/persona-triage", "1.0.0"),
        ("replay", "fixture/persona-triage", "1.0.0"),
        ("patch", "fixture/persona-triage", "1.0.1"),
        ("changes", "fixture/persona-triage", "1.0.2"),
        ("changes-carried-forward", "fixture/persona-triage", "1.0.3"),
        ("second-scope", "other/persona-triage", "1.0.0"),
        ("catalog-child", "fixture/persona-child", "1.0.0"),
        ("edited-fork", "fixture/persona-fork", "1.0.0"),
        ("skills-only-minor", "fixture/persona-fork", "1.1.0"),
        ("private-fork", "fixture/persona-copy", "1.0.0"),
    ] {
        let path = &mut capture.samples.get_mut(case).unwrap()["reply"]["result"]["path"];
        assert_eq!(*path, json!(releases.join(name).join(version)), "{case}");
        *path = json!(format!("/data/persona-releases/{name}/{version}"));
    }
    let actual = json!({"schema":"persona-authoring-v1", "samples":capture.samples});
    if let Some(path) = std::env::var_os("PERSONA_PUBLISH_VECTORS_OUTPUT") {
        fs::write(
            path,
            format!("{}\n", serde_json::to_string_pretty(&actual).unwrap()),
        )
        .unwrap();
    } else {
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors/persona-authoring-v1/publish.json");
        let expected: Value = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
        assert_eq!(actual, expected);
    }
}

/// What an app sends and gets when it asks the person what changed.
async fn collect_changes(capture: &mut Capture, manager: &ManagerRuntime, second: &Value) {
    let read = manager
        .dispatch_persona_authoring(READ, json!({"digest":second}))
        .unwrap();
    let third = save(manager, edit("changes-seed", &read, "Triage by age.\n"));
    for (case, changes, detail) in [
        (
            "changes-missing",
            json!([]),
            json!({"field":"changes", "reason":"missing"}),
        ),
        (
            "changes-not-plain",
            json!(["Sorts requests by age.", "See https://example.test/notes"]),
            json!({"field":"changes[1]", "reason":"text_not_plain"}),
        ),
    ] {
        let mut params = release(case, &third);
        params["changes"] = changes;
        refused(capture, case, params, "release_invalid", detail).await;
    }
    let mut params = release("changes", &third);
    params["changes"] = json!(["Sorts requests by age.", "Answers in shorter sentences."]);
    let prepared = capture.call("changes", PUBLISH_PREPARE, params).await;
    let package = Path::new(prepared["result"]["path"].as_str().unwrap()).join("persona-triage");
    assert_eq!(
        fs::read_to_string(package.join("CHANGELOG.md")).unwrap(),
        "## 1.0.2\n- Sorts requests by age.\n- Answers in shorter sentences.\n"
    );

    let read = manager
        .dispatch_persona_authoring(READ, json!({"digest":third}))
        .unwrap();
    let fourth = save(
        manager,
        edit("changes-next-seed", &read, "Triage by age and size.\n"),
    );
    let mut params = release("changes-next", &fourth);
    params["changes"] = json!(["Looks at the size of a request, too."]);
    let next = capture
        .call("changes-carried-forward", PUBLISH_PREPARE, params)
        .await;
    assert_eq!(next["result"]["changelog"][1]["version"], "1.0.2", "{next}");
}

async fn collect_invalid(
    capture: &mut Capture,
    manager: &ManagerRuntime,
    store: &prefrontal_core_store::AlfonsoCoreStore,
    root: &Path,
    digest: &Value,
) {
    let mut invalid = release("invalid", digest);
    invalid["source"] = json!(" ");
    refused(
        capture,
        "invalid-body",
        invalid,
        "release_invalid",
        json!({"field":"body"}),
    )
    .await;
    let mut invalid = release("invalid", digest);
    invalid["name"] = json!("@wrong/persona-triage");
    refused(
        capture,
        "invalid-name",
        invalid,
        "release_invalid",
        json!({"field":"name"}),
    )
    .await;
    let mut invalid = release("invalid", digest);
    invalid["version"] = json!("v1.0.0");
    refused(
        capture,
        "invalid-version",
        invalid,
        "release_invalid",
        json!({"field":"version"}),
    )
    .await;

    let builtin = save(
        manager,
        create("builtin-release-seed", "builtin", "Built-in child.\n"),
    );
    let mut package = store
        .private_persona(builtin.as_str().unwrap())
        .unwrap()
        .unwrap()
        .bytes
        .checked_package()
        .unwrap();
    package.body["extends"] = json!("swe-head");
    let archived =
        prefrontal_core_store::local_persona::LocalPersonaBytes::from_package(&package).unwrap();
    store
        .seed_disjoint_migrated_persona_for_test(&archived)
        .unwrap();
    refused(
        capture,
        "builtin",
        release("builtin-release", &json!(archived.digest)),
        "release_builtin_base",
        Value::Null,
    )
    .await;
    let missing = json!("a".repeat(64));
    refused(
        capture,
        "missing",
        release("missing", &missing),
        "private_persona_missing",
        json!({"digest":missing}),
    )
    .await;
    let mut oversized = create("oversized-seed", "oversized", "Small prompt.\n");
    oversized["summary"] = json!("s".repeat(65_536));
    refused(
        capture,
        "invalid-size",
        release("oversized", &save(manager, oversized)),
        "release_invalid",
        json!({"field":"size"}),
    )
    .await;
    assert!(!root
        .join("persona-releases/fixture/persona-oversized")
        .exists());

    let outside = root.join("persona-releases/fixture/persona-triage/2.0.0");
    fs::create_dir(&outside).unwrap();
    let mut conflict = release("out-of-band-folder", digest);
    conflict["version"] = json!("2.0.0");
    conflict["license"] = json!("Apache-2.0");
    refused(
        capture,
        "folder-conflict",
        conflict,
        "release_version_exists",
        json!({"name":"@fixture/persona-triage","version":"2.0.0"}),
    )
    .await;
    assert_eq!(fs::read_dir(outside).unwrap().count(), 0);
    let mut other = release("second-scope", digest);
    other["scope"] = json!("other");
    assert_eq!(
        capture.call("second-scope", PUBLISH_PREPARE, other).await["result"]["preview"]["version"],
        "1.0.0"
    );

    fs::write(root.join("persona-releases/blocked"), "not a directory").unwrap();
    let mut blocked = release("blocked", digest);
    blocked["scope"] = json!("blocked");
    refused(
        capture,
        "folder-write-error",
        blocked,
        "release_io_error",
        Value::Null,
    )
    .await;
}

async fn collect_catalog(capture: &mut Capture, manager: &ManagerRuntime, root: &Path) {
    use prefrontal_core_module::persona_selection_test_support::{
        catalog_fixture, package_pin, package_pin_from_bytes, private_parent_flow_pins,
        INHERITED_FLOW, PRIVATE_PARENT,
    };

    const SOURCE: &str = "@example/persona-source";
    const SKILL: &str = "@example/skill-notes";
    let catalog = catalog_fixture(manager, root);
    let [base, flow] = private_parent_flow_pins(root);
    let skill_text = b"---\nname: notes\ndescription: Notes skill fixture\n---\n\nTake notes.\n";
    let skill_manifest = json!({"schema":"ck-package/v1","name":SKILL,"kind":"skill","version":"2.1.0",
        "summary":"Notes skill fixture", "license":"MIT", "source":"https://example.test/",
        "requires":{"capabilities":[],"packages":{}},
        "files":[{"path":"SKILL.md","bytes":skill_text.len(),"sha256":prefrontal_base::catalog_blob::digest(skill_text)}],
        "body":{"entry":"SKILL.md","audience":"developer","scripts":[]}});
    let skill = package_pin_from_bytes(
        root,
        &serde_json::to_vec(&skill_manifest).unwrap(),
        skill_text,
        false,
    );
    let skills = json!([{"skill":SKILL,"need":"optional","delivery":"search"}]);
    let options = json!([{"id":"reply","title":"Reply","default":"notify","values":[
        {"id":"say","title":"Say","message_tool":"say"},
        {"id":"notify","title":"Notify","message_tool":"notify"}]}]);
    let source = package_pin(
        root,
        json!({
            "schema":"ck-package/v1", "kind":"persona", "name":SOURCE,"version":"1.0.0",
            "title":"Catalog source", "summary":"Source with direct pins.","license":"MIT","source":"https://example.test/",
            "requires":{"capabilities":[],"packages":{(PRIVATE_PARENT):"^1.2.3",(INHERITED_FLOW):"^1.2.3",(SKILL):"^2.1.0"}},
            "body":{"prompt":"PROMPT.md","capabilities":[],"skills":skills,"options":options,
                "flows":[{"flow":INHERITED_FLOW,"need":"optional"}]}
        }),
        Some(PRIVATE_PARENT),
        "Catalog source prompt.\n",
        true,
    );
    let pins = vec![base, flow, skill, source];
    catalog.publish(3, &pins).await;

    let mut child = create("child-seed", "child", "Private child.\n");
    child["extends"] = json!(SOURCE);
    let child = save(manager, child);
    let child_release = capture
        .call(
            "catalog-child",
            PUBLISH_PREPARE,
            release("child-release", &child),
        )
        .await;
    assert_eq!(
        child_release["result"]["preview"]["requires"]["packages"],
        json!({(SOURCE):"^1.0.0"})
    );
    let mut cycle = release("cycle", &child);
    cycle["scope"] = json!("example");
    cycle["name"] = json!(PRIVATE_PARENT);
    refused(
        capture,
        "ancestor-cycle",
        cycle,
        "release_invalid",
        json!({"field":"name"}),
    )
    .await;
    assert!(!root
        .join("persona-releases/example/persona-parent")
        .exists());

    let fork = save(
        manager,
        json!({"request_key":"fork-release-seed", "from":{"name":SOURCE,"version":"1.0.0"},"slug":"fork"}),
    );
    let read = manager
        .dispatch_persona_authoring(READ, json!({"digest":fork}))
        .unwrap();
    let fork_edit = save(
        manager,
        edit("fork-edit-seed", &read, "Edited fork prompt.\n"),
    );
    manager
        .dispatch_persona_authoring(
            DELETE,
            json!({"request_key":"delete-first-fork","digest":fork}),
        )
        .unwrap();
    let prepared = capture
        .call(
            "edited-fork",
            PUBLISH_PREPARE,
            release("fork-release", &fork_edit),
        )
        .await;
    let preview = &prepared["result"]["preview"];
    assert_eq!(
        preview["forked_from"],
        json!({"name":SOURCE,"version":"1.0.0"})
    );
    assert_eq!(preview["body"]["skills"], skills);
    assert_eq!(preview["body"]["options"], options);
    assert_eq!(
        preview["requires"]["packages"],
        json!({(PRIVATE_PARENT):"^1.2.3",(INHERITED_FLOW):"^1.2.3",(SKILL):"^2.1.0"})
    );
    assert!(preview.get("message_tool_snapshot").is_none());
    let package = Path::new(prepared["result"]["path"].as_str().unwrap()).join("persona-fork");
    let pin = package_pin_from_bytes(
        root,
        &fs::read(package.join("ck.json")).unwrap(),
        &fs::read(package.join("PROMPT.md")).unwrap(),
        true,
    );
    let mut with_release = pins.clone();
    with_release.push(pin);
    catalog.publish(4, &with_release).await;
    assert!(catalog
        .consumer
        .installed_packages()
        .persona_pin("@fixture/persona-fork")
        .is_some());

    let edited = manager
        .dispatch_persona_authoring(READ, json!({"digest":fork_edit}))
        .unwrap();
    let mut skills_edit = edit(
        "fork-skills-edit-seed",
        &edited,
        edited["prompt"].as_str().unwrap(),
    );
    skills_edit["body"]["skills"] = json!([]);
    let skills_edit = save(manager, skills_edit);
    let bumped = capture
        .call(
            "skills-only-minor",
            PUBLISH_PREPARE,
            release("fork-skills-release", &skills_edit),
        )
        .await;
    assert_eq!(bumped["result"]["preview"]["version"], "1.1.0", "{bumped}");

    let copy = save(
        manager,
        json!({"request_key":"copy-release-seed", "from":{"digest":fork_edit},"slug":"copy"}),
    );
    let reply = capture
        .call(
            "private-fork",
            PUBLISH_PREPARE,
            release("copy-release", &copy),
        )
        .await;
    assert!(reply["result"]["preview"].is_object());
    assert!(reply["result"]["preview"].get("forked_from").is_none());

    catalog.publish(5, &[]).await;
    // Missing dependencies are reported before checking whether the release matches the last prepare.
    let missing = capture
        .call(
            "dependency-missing",
            PUBLISH_PREPARE,
            release("child-with-missing-base", &child),
        )
        .await;
    error(&missing, "persona_dependency_missing");
    assert_eq!(missing["detail"]["version"], "1.2.3");
    assert!(missing["detail"]["package"].is_string());

    // The same request, with the app's word that it reads causes: only they are added.
    let mut told = capture
        .call(
            "dependency-missing-app-reads-causes",
            PUBLISH_PREPARE,
            reads_causes(release("child-with-missing-base", &child)),
        )
        .await;
    let causes = told["detail"].as_object_mut().unwrap().remove("causes");
    assert_eq!(told, missing);
    assert_eq!(
        causes.unwrap()[0]["values"]["part"],
        missing["detail"]["package"]
    );
}

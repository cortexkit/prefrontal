use std::fs;

use prefrontal_base::catalog_blob::BlobCache;
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests};
use prefrontal_test_support::ScratchDir;

use super::*;
use crate::persona_authoring::{dispatch, SAVE};

fn open(root: &Path) -> AlfonsoCoreStore {
    open_migrated_for_tests(&dev_descriptor(
        "persona-release",
        root.join("store.sqlite").to_string_lossy(),
    ))
    .unwrap()
}

fn save(store: &AlfonsoCoreStore, root: &Path, mut input: Value) -> String {
    input["skills"] = json!([]);
    input["flows"] = json!([]);
    input["options"] = json!([]);
    dispatch(
        store,
        &Default::default(),
        &BlobCache::for_database(&root.join("store.sqlite")),
        SAVE,
        input,
    )
    .unwrap()["digest"]
        .as_str()
        .unwrap()
        .into()
}

fn draft(prompt: &str, key: &str) -> Value {
    json!({"request_key":key,"slug":key,"title":"Release title","summary":"Test persona",
        "prompt":prompt,"capabilities":[]})
}

fn request(digest: &str, key: &str) -> Value {
    json!({"digest":digest,"request_key":key,"scope":"fixture","name":"@fixture/persona-release",
        "license":"MIT","source":"https://example.test/persona-release"})
}

fn execute(store: &AlfonsoCoreStore, root: &Path, params: &Value) -> Result<Value, ErrorBody> {
    prepare(store, Some(root), &Default::default(), params)
}

fn start(store: &AlfonsoCoreStore, root: &Path, params: &Value) -> (ReleaseIntent, Running) {
    match begin(store, Some(root), &Default::default(), params).unwrap() {
        Admission::Begin(intent, running) => (intent, running),
        Admission::Replay(_) => panic!("expected a new intent"),
    }
}

#[test]
fn release_versions_survive_restart_and_apply_refusal_order() {
    let root = ScratchDir::new("persona-release-versions");
    let store = open(root.path());
    let first = request(
        &save(&store, root.path(), draft("First prompt.\n", "first")),
        "first",
    );
    let initial = execute(&store, root.path(), &first).unwrap();
    assert_eq!(initial["preview"]["version"], "1.0.0");
    assert_eq!(initial["preview"]["title"], "Release title");
    drop(store);

    let store = open(root.path());
    reconcile_on_boot(&store).unwrap();
    let mut second = request(
        &save(&store, root.path(), draft("Second prompt.\n", "second")),
        "second",
    );
    assert_eq!(
        execute(&store, root.path(), &second).unwrap()["preview"]["version"],
        "1.0.1"
    );
    drop(store);

    let store = open(root.path());
    reconcile_on_boot(&store).unwrap();
    let mut third = draft("Second prompt.\n", "third");
    third["capabilities"] = json!([{"capability":"prefrontal:board/v1","need":"mandatory"}]);
    let mut third = request(&save(&store, root.path(), third), "third");
    assert_eq!(
        execute(&store, root.path(), &third).unwrap()["preview"]["version"],
        "1.1.0"
    );
    third["request_key"] = json!("unchanged");
    for version in [None, Some("1.1.0"), Some("3.0.0")] {
        if let Some(version) = version {
            third["version"] = json!(version);
        }
        assert_eq!(
            execute(&store, root.path(), &third).unwrap_err().code,
            "release_unchanged"
        );
    }
    second["version"] = json!("1.1.0");
    second["request_key"] = json!("older");
    assert_eq!(
        execute(&store, root.path(), &second).unwrap_err().code,
        "release_version_exists"
    );
    third.as_object_mut().unwrap().remove("version");
    third["license"] = json!("Apache-2.0");
    assert_eq!(
        execute(&store, root.path(), &third).unwrap()["preview"]["version"],
        "1.1.1"
    );
    assert_eq!(execute(&store, root.path(), &first).unwrap(), initial);
}

#[test]
fn release_live_intent_blocks_its_name_and_key_then_rebases_default_version() {
    let root = ScratchDir::new("persona-release-interleave");
    let store = open(root.path());
    let bytes = save(&store, root.path(), draft("Prompt.\n", "base"));
    execute(&store, root.path(), &request(&bytes, "first")).unwrap();
    let mut high = request(&bytes, "high");
    high["license"] = json!("Apache-2.0");
    high["version"] = json!("2.0.0");
    let (intent, running) = start(&store, root.path(), &high);
    let mut patch = request(&bytes, "patch");
    patch["source"] = json!("https://example.test/new-source");
    assert_eq!(
        execute(&store, root.path(), &patch).unwrap_err().code,
        "release_in_progress"
    );
    let mut other_scope = high.clone();
    other_scope["scope"] = json!("other");
    other_scope.as_object_mut().unwrap().remove("name");
    let refused = execute(&store, root.path(), &other_scope).unwrap_err();
    assert_eq!(refused.code, "release_in_progress");
    assert_eq!(
        refused.detail,
        Some(json!({"name":"@fixture/persona-release"}))
    );
    assert!(!root.join("persona-releases/other").exists());
    assert!(!files::path(&intent).exists());

    put_folder(&store, &intent).unwrap();
    store.finish_persona_release(&intent.key, true).unwrap();
    drop(running);
    assert_eq!(
        execute(&store, root.path(), &high).unwrap(),
        intent.plan.reply
    );
    assert_eq!(
        execute(&store, root.path(), &patch).unwrap()["preview"]["version"],
        "2.0.1"
    );
}

#[test]
fn release_reuses_identical_folder_and_only_caps_manifest_bytes() {
    let root = ScratchDir::new("persona-release-size");
    let store = open(root.path());
    let prompt = "Prompt bytes.\n".repeat(5000);
    let digest = save(&store, root.path(), draft(&prompt, "large"));
    let params = request(&digest, "identical");
    let (intent, running) = start(&store, root.path(), &params);
    put_folder(&store, &intent).unwrap();
    let package = files::path(&intent).join("persona-release");
    let manifest = fs::read(package.join("ck.json")).unwrap();
    assert!(manifest.len() <= 65_536 && manifest.len() + prompt.len() > 65_536);
    // Leave the files but remove the reservation, as with a folder made out of band.
    store.finish_persona_release(&intent.key, false).unwrap();
    drop(running);
    assert_eq!(
        execute(&store, root.path(), &params).unwrap(),
        intent.plan.reply
    );
    assert_eq!(
        fs::read(package.join("PROMPT.md")).unwrap(),
        prompt.as_bytes()
    );
    assert!(store.open_persona_releases().unwrap().is_empty());
}

#[test]
fn release_refuses_existing_folder_with_wrong_layout() {
    let root = ScratchDir::new("persona-release-folder-conflict");
    let store = open(root.path());
    let digest = save(&store, root.path(), draft("Prompt.\n", "folder-conflict"));
    let params = request(&digest, "folder-conflict");
    let (intent, running) = start(&store, root.path(), &params);
    put_folder(&store, &intent).unwrap();
    store.finish_persona_release(&intent.key, false).unwrap();
    drop(running);

    let version = files::path(&intent);
    let package = version.join("persona-release");
    let assert_refused = || {
        let error = execute(&store, root.path(), &params).unwrap_err();
        assert_eq!(error.code, "release_version_exists");
        assert_eq!(
            error.detail,
            Some(json!({"name":"@fixture/persona-release","version":"1.0.0"}))
        );
    };

    let extra_package = version.join("extra-package");
    fs::create_dir(&extra_package).unwrap();
    assert_refused();
    fs::remove_dir(extra_package).unwrap();

    let extra_file = package.join("EXTRA.md");
    fs::write(&extra_file, "extra file").unwrap();
    assert_refused();
    fs::remove_file(extra_file).unwrap();

    let prompt = package.join("PROMPT.md");
    let moved_prompt = package.join("moved-prompt.md");
    let wrong_case = package.join("prompt.md");
    fs::rename(&prompt, &moved_prompt).unwrap();
    fs::rename(&moved_prompt, &wrong_case).unwrap();
    assert_refused();
    fs::rename(wrong_case, &moved_prompt).unwrap();
    fs::rename(moved_prompt, prompt).unwrap();

    fs::rename(package, version.join("wrong-package")).unwrap();
    assert_refused();
    assert!(store.open_persona_releases().unwrap().is_empty());
}

#[test]
fn release_refuses_windows_device_names_in_scope_and_slug() {
    let root = ScratchDir::new("persona-release-device-name");
    let store = open(root.path());
    let digest = save(&store, root.path(), draft("Prompt.\n", "device-name"));
    for (scope, slug) in [
        ("con", "persona-release"),
        ("fixture", "lpt0"),
        ("fixture", "com9"),
    ] {
        let mut params = request(&digest, "device-name");
        params["scope"] = json!(scope);
        params["name"] = json!(format!("@{scope}/{slug}"));
        let error = execute(&store, root.path(), &params).unwrap_err();
        assert_eq!(error.code, "release_invalid");
        assert_eq!(error.detail, Some(json!({"field":"name"})));
    }
    assert!(!root.join("persona-releases").exists());
}

#[test]
fn release_recovers_renamed_folder_before_retry_with_or_without_restart() {
    for restart in [false, true] {
        let root = ScratchDir::new("persona-release-reconcile");
        let store = open(root.path());
        let digest = save(&store, root.path(), draft("Prompt.\n", "recover"));
        let k1 = request(&digest, "k1");
        let (intent, running) = start(&store, root.path(), &k1);
        put_folder(&store, &intent).unwrap();
        let expected = intent.plan.reply.clone();
        store.fail_persona_release_commit_for_test(true).unwrap();
        let error = store.finish_persona_release(&intent.key, true).unwrap_err();
        assert!(format!("{error:?}").contains("persona release commit fault"));
        assert_eq!(store.open_persona_releases().unwrap().len(), 1);
        store.fail_persona_release_commit_for_test(false).unwrap();
        drop(running);
        let store = if restart {
            drop(store);
            let reopened = open(root.path());
            reconcile_on_boot(&reopened).unwrap();
            reopened
        } else {
            store
        };
        check_recovered(&store, root.path(), k1, &expected);
    }
}

#[test]
fn release_recovers_after_process_killed_after_rename() {
    const CHILD: &str = "PREFRONTAL_RELEASE_KILL_TEST_ROOT";
    fn ready(root: &Path) -> PathBuf {
        root.join("renamed.json")
    }

    if let Some(root) = std::env::var_os(CHILD).map(PathBuf::from) {
        let store = open(&root);
        let digest = save(&store, &root, draft("Killed process prompt.\n", "killed"));
        let params = request(&digest, "k1");
        let (intent, _running) = start(&store, &root, &params);
        put_folder(&store, &intent).unwrap();
        fs::write(
            ready(&root),
            json!({"params":params,"reply":intent.plan.reply}).to_string(),
        )
        .unwrap();
        // The parent kills this process while its intent is still owned.
        std::thread::park_timeout(std::time::Duration::from_secs(30));
        panic!("parent did not kill the release fixture");
    }

    let root = ScratchDir::new("persona-release-killed");
    let mut child = std::process::Command::new(
        prefrontal_test_support::current_test_exe().unwrap(),
    )
    .args([
        "--exact",
        "persona_authoring::publish::tests::release_recovers_after_process_killed_after_rename",
    ])
    .env(CHILD, root.path())
    .spawn()
    .unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let evidence = loop {
        if let Ok(bytes) = fs::read(ready(root.path())) {
            if let Ok(evidence) = serde_json::from_slice::<Value>(&bytes) {
                break Some(evidence);
            }
        }
        assert!(
            child.try_wait().unwrap().is_none(),
            "child exited before renaming its folder"
        );
        if std::time::Instant::now() >= deadline {
            break None;
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    };
    child.kill().unwrap();
    assert!(!child.wait().unwrap().success());
    let evidence = evidence.expect("child never renamed its folder");
    let store = open(root.path());
    assert_eq!(store.open_persona_releases().unwrap().len(), 1);
    reconcile_on_boot(&store).unwrap();
    check_recovered(
        &store,
        root.path(),
        evidence["params"].clone(),
        &evidence["reply"],
    );
}

fn check_recovered(store: &AlfonsoCoreStore, root: &Path, k1: Value, expected: &Value) {
    let mut k2 = k1.clone();
    k2["request_key"] = json!("k2");
    assert_eq!(
        execute(store, root, &k2).unwrap_err().code,
        "release_unchanged"
    );
    assert_eq!(&execute(store, root, &k1).unwrap(), expected);
    let mut explicit = k1;
    explicit["version"] = json!("1.0.0");
    assert_eq!(
        execute(store, root, &explicit).unwrap_err().code,
        "request_key_conflict"
    );
    assert!(store.open_persona_releases().unwrap().is_empty());
    assert_eq!(
        fs::read_dir(root.join("persona-releases/fixture/persona-release"))
            .unwrap()
            .count(),
        1
    );
}

#[test]
fn a_release_carries_the_changes_of_every_version_since_the_first_notes() {
    let root = ScratchDir::new("persona-release-changes");
    let store = open(root.path());
    let release = |prompt: &str, key: &str, changes: Option<Value>| {
        let mut params = request(&save(&store, root.path(), draft(prompt, key)), key);
        if let Some(changes) = changes {
            params["changes"] = changes;
        }
        execute(&store, root.path(), &params)
    };
    // Only a first release may come without notes when the app asks for them.
    let first = release("One.\n", "one", Some(json!([]))).unwrap();
    assert!(first.get("changelog").is_none(), "{first}");
    let refused = release("Two.\n", "two", Some(json!([]))).unwrap_err();
    assert_eq!(refused.code, "release_invalid");
    assert_eq!(
        refused.detail,
        Some(json!({"field":"changes", "reason":"missing"}))
    );
    let linked = release(
        "Two.\n",
        "two",
        Some(json!(["Fine.", "See https://a.test"])),
    );
    assert_eq!(
        linked.unwrap_err().detail,
        Some(json!({"field":"changes[1]", "reason":"text_not_plain"}))
    );

    let second = release("Two.\n", "two", Some(json!([" Says two. "]))).unwrap();
    assert_eq!(
        second["changelog"],
        json!([{"version":"1.0.1", "changes":["Says two."]}])
    );
    let mut unchanged = request(&save(&store, root.path(), draft("Two.\n", "two")), "again");
    unchanged["changes"] = json!(["Other notes."]);
    assert_eq!(
        execute(&store, root.path(), &unchanged).unwrap_err().code,
        "release_unchanged"
    );

    let third = release(
        "Three.\n",
        "three",
        Some(json!(["Says three.", "Shorter."])),
    )
    .unwrap();
    let package = Path::new(third["path"].as_str().unwrap()).join("persona-release");
    assert_eq!(
        fs::read_to_string(package.join("CHANGELOG.md")).unwrap(),
        "## 1.0.2\n- Says three.\n- Shorter.\n\n## 1.0.1\n- Says two.\n"
    );
    let listed = &third["preview"]["files"];
    assert_eq!(listed[0]["path"], "CHANGELOG.md");
    assert_eq!(listed[1]["path"], "PROMPT.md");

    // An older app leaves 1.0.3 without notes. A file that named 1.0.2 but not
    // 1.0.3 would be refused, so the next one starts anew.
    let silent = release("Four.\n", "four", None).unwrap();
    assert!(silent.get("changelog").is_none(), "{silent}");
    let fifth = release("Five.\n", "five", Some(json!(["Says five."]))).unwrap();
    assert_eq!(
        fifth["changelog"],
        json!([{"version":"1.0.4", "changes":["Says five."]}])
    );
}

#[test]
fn a_release_with_changes_is_finished_after_a_restart() {
    let root = ScratchDir::new("persona-release-changes-restart");
    let store = open(root.path());
    let mut params = request(&save(&store, root.path(), draft("One.\n", "one")), "one");
    params["changes"] = json!(["First."]);
    let (intent, running) = start(&store, root.path(), &params);
    files::put(&intent).unwrap();
    drop(running);
    drop(store);

    let store = open(root.path());
    reconcile_on_boot(&store).unwrap();
    let replayed = execute(&store, root.path(), &params).unwrap();
    assert_eq!(replayed, intent.plan.reply);
    assert_eq!(
        replayed["changelog"],
        json!([{"version":"1.0.0", "changes":["First."]}])
    );
}

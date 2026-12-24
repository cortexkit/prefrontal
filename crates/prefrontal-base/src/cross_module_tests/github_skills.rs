use crate::catalog_generation::CatalogRefusal;
use crate::catalog_github_skill::server::{refusing_address, rerun_test, Archive, Reply, Server};
use crate::catalog_github_skill::{
    content_listing, entry_from_parts, marker_source, placement, prefetch_reply, Bundle, Entry,
    File, HashReport, Marker, Sources, MARKER,
};
use prefrontal_test_support::ScratchDir;
use serde_json::{json, Value};
use std::fs;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const SAMPLES: &str =
    include_str!("../../../../test-vectors/entorhinal-catalog-github-skills-v1/consumer.json");
const INSTALL: &str =
    include_str!("../../../../test-vectors/entorhinal-catalog-github-skills-v1/install.json");

/// Fetches as the callers do, off the async worker threads.
async fn checked(source: &Sources, entry: &Entry) -> Result<Bundle, CatalogRefusal> {
    let (source, entry) = (source.clone(), entry.clone());
    tokio::task::spawn_blocking(move || source.checked(&entry))
        .await
        .unwrap()
}

const COMMIT: &str = "0123456789abcdef0123456789abcdef01234567";
const FIRST_TEXT: &[u8] = b"---\nname: folder-check\ndescription: Check folders.\n---\nOld text\n";
const NEXT_TEXT: &[u8] = b"---\nname: folder-check\ndescription: Check folders.\n---\nNew text\n";

struct InstallWire(Mutex<Value>);

#[async_trait::async_trait]
impl crate::catalog_blob::CatalogWire for InstallWire {
    async fn call(&self, method: &str, _: Value) -> Result<Vec<u8>, CatalogRefusal> {
        assert_eq!(method, crate::catalog_install::INSTALL_GENERATION_OP);
        Ok(serde_json::to_vec(&json!({"result": self.0.lock().unwrap().clone()})).unwrap())
    }
}

fn pin(entry: &Entry) -> Value {
    json!({"source":"github","name":entry.name(),"repository":entry.repository(),"skill":entry.skill(),
        "version":entry.commit(),"content_sha256":entry.content_sha256(),"kind":"skill","root":true,"incarnation":"fixture"})
}

fn target(entry: &Entry, generation: u64) -> Value {
    json!({"generation":generation,"ready":[],"active":{"target":"install","state":"active",
        "generation_id":generation.to_string(),"closure":[pin(entry)],"pin_digest":"fixture"},
        "locked":[{"name":entry.name(),"incarnation":"fixture"}]})
}

#[test]
fn github_skill_entorhinal_generation_vectors() {
    let cases: Vec<Value> = serde_json::from_str(INSTALL).unwrap();
    let generation = |name| {
        let case = cases.iter().find(|case| case["case"] == name).unwrap();
        crate::catalog_generation::decode_result::<crate::catalog_install::InstallTarget>(
            case["reply_bytes"].as_str().unwrap().as_bytes(),
        )
        .unwrap()
    };
    let target = generation("ready");
    let pin = &target.ready[0].closure[0];
    assert!(target.locked_pin(pin));
    assert_eq!(
        pin.github.as_ref().unwrap().repository(),
        "cortexkit/skills"
    );
    assert_eq!(pin.github.as_ref().unwrap().skill(), "board-usage");
    let value = serde_json::to_value(pin).unwrap();
    for field in [
        "manifest_sha256",
        "archive_sha256",
        "publisher_fingerprint",
        "publisher",
    ] {
        assert!(value.get(field).is_none(), "{field}: {value}");
    }
    assert_eq!(
        generation("degraded_pending").pending_error.unwrap()["code"],
        "source_hash_mismatch"
    );
}

#[test]
fn github_skill_entorhinal_consumer_requests_and_replies() {
    let cases: Vec<Value> = serde_json::from_str(SAMPLES).unwrap();
    for (case, method) in cases
        .iter()
        .zip(["catalog_consumer.check", "catalog_consumer.prefetch"])
    {
        let request: Value = serde_json::from_str(case["request_bytes"].as_str().unwrap()).unwrap();
        assert_eq!(request["method"], method);
        let pins = crate::catalog_consumer::test_consumer_pins(request["params"].clone());
        let pin = &pins[0];
        assert_eq!(pin.name, "github:cortexkit/skills#board-usage");
        assert_eq!(pin.version, "0123456789abcdef0123456789abcdef01234567");
        assert!(pin.root);
        let reply: Value = serde_json::from_str(case["reply_bytes"].as_str().unwrap()).unwrap();
        if method.ends_with("prefetch") {
            let report = HashReport {
                name: pin.name.clone(),
                content_sha256: pin.github.as_ref().unwrap().content_sha256().into(),
            };
            assert_eq!(prefetch_reply(vec![report], true), reply["result"]);
        } else {
            assert!(reply["result"]["card_section"].is_string());
            assert_eq!(reply["result"]["ok"], true);
        }
    }
}

// The install target is read again every 5 s until Entorhinal's marker is live,
// and at least every 5 minutes after. A GitHub skill whose placement keeps
// failing must not make each unchanged read restage and republish everything.
#[tokio::test]
async fn an_unchanged_target_with_a_lasting_placement_conflict_is_not_republished_on_every_read() {
    let scratch = ScratchDir::new("github-skill-conflict-reread");
    let home = scratch.path().join("home");
    let installed = home.join(".agents/skills/folder-check");
    fs::create_dir_all(&installed).unwrap();
    fs::write(installed.join("SKILL.md"), b"hand-written").unwrap();
    let source = Sources::test(scratch.path().join("data"), home, "http://github.invalid");
    let entry = entry_from_parts(
        "github:example-org/demo#folder-check",
        &"1".repeat(40),
        &"2".repeat(64),
    )
    .unwrap();
    let wire = Arc::new(InstallWire(Mutex::new(target(&entry, 1))));
    let cache = crate::catalog_blob::BlobCache::new(scratch.path().join("blobs"))
        .with_github_skills(source);
    let consumer = crate::catalog_consumer::CatalogConsumer::new(wire, cache);
    consumer.read_install_target().await.unwrap();
    assert_eq!(
        consumer
            .installed_packages()
            .skill_placement_failure(entry.name())
            .unwrap()
            .code,
        "skill_placement_conflict"
    );
    let mut selections = consumer.install_selection_changes();
    selections.mark_unchanged();
    consumer.read_install_target().await.unwrap();
    assert!(
        !selections.has_changed().unwrap(),
        "an unchanged target with the same placement failure was restaged and republished"
    );
}

#[tokio::test]
async fn an_unreachable_github_skill_is_not_fetched_again_on_every_read() {
    let scratch = ScratchDir::new("github-skill-unreachable-reread");
    let home = scratch.path().join("home");
    fs::create_dir(&home).unwrap();
    let source = Sources::test(
        scratch.path().join("data"),
        home.clone(),
        &refusing_address(),
    );
    let entry = entry_from_parts(
        "github:example-org/demo#folder-check",
        &"1".repeat(40),
        &"2".repeat(64),
    )
    .unwrap();
    let wire = Arc::new(InstallWire(Mutex::new(target(&entry, 1))));
    let cache = crate::catalog_blob::BlobCache::new(scratch.path().join("blobs"))
        .with_github_skills(source.clone());
    let consumer = crate::catalog_consumer::CatalogConsumer::new(wire, cache);
    consumer.read_install_target().await.unwrap();
    assert_eq!(
        consumer
            .installed_packages()
            .skill_placement_failure(entry.name())
            .unwrap()
            .code,
        "skill_source_unavailable"
    );
    assert_eq!(source.fetches(), 1);

    let mut selections = consumer.install_selection_changes();
    selections.mark_unchanged();
    consumer.read_install_target().await.unwrap();
    assert_eq!(source.fetches(), 1, "the failed source was fetched again");
    assert!(!selections.has_changed().unwrap());
    assert!(!home.join(".agents/skills/folder-check").exists());
}

#[tokio::test]
async fn github_skill_fetch_update_cache_conflict_and_removal() {
    let scratch = ScratchDir::new("github-skill-fetch");
    let home = scratch.path().join("home");
    fs::create_dir(&home).unwrap();
    let [first, next, root_commit, unsupported_commit] = ["a", "b", "c", "d"].map(|c| c.repeat(40));
    let server = Server::archives([
        Archive::of(&first)
            .file("SKILL.md", NEXT_TEXT)
            .folder("skills")
            .folder("skills/folder-check")
            .file("skills/folder-check/SKILL.md", FIRST_TEXT),
        Archive::of(&next)
            .file("SKILL.md", NEXT_TEXT)
            .folder("folder-check")
            .file("folder-check/SKILL.md", NEXT_TEXT)
            .file("folder-check/notes.md", b"new file\n"),
        Archive::of(&root_commit).file("SKILL.md", NEXT_TEXT),
        Archive::of(&unsupported_commit)
            .file("SKILL.md", NEXT_TEXT)
            .folder("vendor"),
    ]);

    let source = Sources::test(scratch.path().join("data"), home.clone(), &server.url);
    let entry = |version: &str, files: &[(&str, &[u8])]| {
        let files = files
            .iter()
            .map(|(path, bytes)| File {
                path: (*path).into(),
                mode: "100644".into(),
                bytes: bytes.to_vec(),
            })
            .collect::<Vec<_>>();
        entry_from_parts(
            "github:example-org/demo#folder-check",
            version,
            &crate::catalog_blob::digest(content_listing(&files).unwrap().as_bytes()),
        )
        .unwrap()
    };
    let old = entry(&first, &[("SKILL.md", FIRST_TEXT)]);
    let new = entry(
        &next,
        &[("SKILL.md", NEXT_TEXT), ("notes.md", b"new file\n")],
    );
    let mismatch = entry_from_parts(new.name(), new.commit(), &"0".repeat(64)).unwrap();
    let root = entry(&root_commit, &[("SKILL.md", NEXT_TEXT)]);
    let unsupported =
        entry_from_parts(root.name(), &unsupported_commit, root.content_sha256()).unwrap();
    assert_eq!(checked(&source, &root).await.unwrap().folder, "");
    assert_eq!(
        checked(&source, &unsupported).await.unwrap_err().code,
        "skill_source_unsupported"
    );
    let error = checked(&source, &mismatch).await.unwrap_err();
    assert_eq!(error.code, "source_hash_mismatch");
    assert_eq!(error.detail["actual"], new.content_sha256());
    assert!(!source.cache_path(&mismatch).exists());
    let wire = Arc::new(InstallWire(Mutex::new(target(&old, 1))));
    let cache = crate::catalog_blob::BlobCache::new(scratch.path().join("blobs"))
        .with_github_skills(source.clone());
    let consumer = crate::catalog_consumer::CatalogConsumer::new(wire.clone(), cache);
    let principal = subc_protocol::Principal::Reserved {
        module_id: "entorhinal".into(),
    };
    let unavailable = entry_from_parts(
        "github:example-org/demo#unavailable",
        &"9".repeat(40),
        &"9".repeat(64),
    )
    .unwrap();
    let prefetch = consumer.internal(Some(&principal), crate::catalog_consumer::PREFETCH_OP,
        json!({"generation_id":"fixture","packages":[pin(&mismatch),pin(&unavailable),pin(&unsupported)]})).await.unwrap();
    assert_eq!(
        prefetch,
        json!({"ready":true,"github_skills":[{"name":new.name(),"content_sha256":new.content_sha256()}]})
    );
    assert!(!source.cache_path(&mismatch).exists());
    assert!(!source.cache_path(&new).exists());
    let review = consumer
        .internal(
            Some(&principal),
            crate::catalog_consumer::CHECK_OP,
            json!({"plan_id":"fixture","packages":[pin(&new)]}),
        )
        .await
        .unwrap();
    assert_eq!(review["ok"], true, "{review}");
    let card = review["card_section"].as_str().unwrap();
    for expected in [
        "example-org/demo",
        "folder-check/",
        &next,
        "notes.md",
        "-Old text",
        "+New text",
    ] {
        assert!(card.contains(expected), "{expected:?} missing in {card}");
    }

    let installed = home.join(".agents/skills/folder-check");
    fs::create_dir_all(&installed).unwrap();
    fs::write(installed.join("SKILL.md"), b"hand-written").unwrap();
    consumer.read_install_target().await.unwrap();
    assert_eq!(
        consumer
            .installed_packages()
            .skill_placement_failure(old.name())
            .unwrap()
            .code,
        "skill_placement_conflict"
    );
    assert_eq!(
        source.reconcile(&[&new])[new.name()].code,
        "skill_placement_conflict"
    );
    assert_eq!(
        fs::read(installed.join("SKILL.md")).unwrap(),
        b"hand-written"
    );
    assert!(source.reconcile(&[]).is_empty());
    assert!(installed.exists());
    let other = entry_from_parts(
        "github:other/demo#folder-check",
        new.commit(),
        new.content_sha256(),
    )
    .unwrap();
    fs::write(installed.join(MARKER), serde_json::to_vec(&other).unwrap()).unwrap();
    assert_eq!(
        source.reconcile(&[&new])[new.name()].code,
        "skill_placement_conflict"
    );
    assert_eq!(
        placement::read_marker(&installed),
        Some(Marker::Github(other))
    );
    fs::remove_dir_all(&installed).unwrap();
    consumer.read_install_target().await.unwrap();
    assert!(consumer
        .installed_packages()
        .skill_placement_failure(old.name())
        .is_none());
    assert_eq!(fs::read(installed.join("SKILL.md")).unwrap(), FIRST_TEXT);
    let private = crate::persona::private::compile(
        &crate::persona::private::AuthoredLayer {
            slug: "placement-check".into(),
            title: "Placement check".into(),
            summary: "A private persona with one GitHub skill".into(),
            prompt: "Check placement.\n".into(),
            body: json!({"prompt":"PROMPT.md","capabilities":[],"flows":[],"skills":[
                {"skill":old.name(),"commit":old.commit(),"content_sha256":old.content_sha256(),
                 "need":"optional","delivery":"search"}
            ]}),
            requires: None,
        },
        &consumer.installed_packages(),
        &consumer.cache,
    )
    .unwrap()
    .checked_package()
    .unwrap();
    let verify =
        || crate::persona::private::verify_dependencies(&private, &consumer.installed_packages());
    assert!(verify().is_ok());
    // The local placement can become occupied even though the catalog pin is unchanged.
    fs::remove_dir_all(&installed).unwrap();
    fs::create_dir(&installed).unwrap();
    fs::write(installed.join("SKILL.md"), b"hand-written").unwrap();
    consumer.read_install_target().await.unwrap();
    let error = verify().unwrap_err();
    assert_eq!(error.code, "persona_dependency_missing");
    assert_eq!(
        error.detail,
        Some(json!({"package":old.name(),"version":old.commit()}))
    );
    fs::remove_dir_all(&installed).unwrap();
    consumer.read_install_target().await.unwrap();
    assert!(verify().is_ok());

    *wire.0.lock().unwrap() = target(&new, 2);
    consumer.read_install_target().await.unwrap();
    assert_eq!(fs::read(installed.join("SKILL.md")).unwrap(), NEXT_TEXT);
    assert_eq!(
        marker_source(&installed, "folder-check").unwrap(),
        format!("github.com/example-org/demo at {}", &next[..7])
    );
    *wire.0.lock().unwrap() = json!({"generation":3,"locked":[],"ready":[],"active":null});
    consumer.read_install_target().await.unwrap();
    assert!(!installed.exists());
    assert!(source.cache_path(&new).join("SKILL.md").is_file());
}

#[test]
fn github_skills_install_where_no_program_can_be_found() {
    rerun_test(
        "cross_module_tests::github_skills::github_skill_fetch_update_cache_conflict_and_removal",
        &[("PATH", "")],
    );
}

const NAMES: [&str; 5] = ["one", "two", "three", "four", "five"];

/// Five skills of one commit, and the archive with all of them.
fn five_skills() -> (Vec<Entry>, Vec<u8>) {
    let mut archive = Archive::of(COMMIT).folder("skills");
    let mut entries = Vec::new();
    for name in NAMES {
        let text = format!("---\nname: {name}\ndescription: Skill {name}.\n---\nText\n");
        archive = archive
            .folder(&format!("skills/{name}"))
            .file(&format!("skills/{name}/SKILL.md"), text.as_bytes());
        let file = File {
            path: "SKILL.md".into(),
            mode: "100644".into(),
            bytes: text.into_bytes(),
        };
        let name = format!("github:example-org/demo#{name}");
        entries.push(
            entry_from_parts(
                &name,
                COMMIT,
                &crate::catalog_blob::digest(content_listing(&[file]).unwrap().as_bytes()),
            )
            .unwrap(),
        );
    }
    (entries, archive.gzip())
}

/// A server with this archive that counts its requests and fails while told to.
fn counting_server(body: Vec<u8>, fails: &Arc<AtomicBool>) -> (Server, Arc<AtomicUsize>) {
    let requests = Arc::new(AtomicUsize::new(0));
    let server = Server::start({
        let (requests, fails) = (Arc::clone(&requests), Arc::clone(fails));
        move |_| {
            requests.fetch_add(1, Ordering::SeqCst);
            if fails.load(Ordering::SeqCst) {
                Reply::status(503)
            } else {
                Reply::archive(body.clone())
            }
        }
    });
    (server, requests)
}

#[tokio::test]
async fn one_check_prefetch_or_placement_pass_downloads_the_archive_of_a_commit_once() {
    use crate::catalog_consumer::{CatalogConsumer, CHECK_OP, PREFETCH_OP};
    let entries = |entries: &[Entry]| entries.iter().map(pin).collect::<Vec<_>>();
    let entorhinal = subc_protocol::Principal::Reserved {
        module_id: "entorhinal".into(),
    };
    for run in [CHECK_OP, PREFETCH_OP, "placement"] {
        let (wanted, body) = five_skills();
        let fails = Arc::new(AtomicBool::new(true));
        let (server, requests) = counting_server(body, &fails);
        let scratch = ScratchDir::new("github-skill-one-run");
        let home = scratch.path().join("home");
        fs::create_dir(&home).unwrap();
        let source = Sources::test(scratch.path().join("data"), home, &server.url);
        let archives_left = || {
            fs::read_dir(scratch.path().join("data/scratch"))
                .unwrap()
                .count()
        };
        let cache = crate::catalog_blob::BlobCache::new(scratch.path().join("blobs"))
            .with_github_skills(source.clone());
        let target = json!({"generation":1,"locked":[],"ready":[],"active":null});
        let consumer = CatalogConsumer::new(Arc::new(InstallWire(Mutex::new(target))), cache);
        let params =
            json!({"plan_id":"plan", "generation_id":"generation", "packages":entries(&wanted)});
        // Whether the run got every skill.
        let go = || async {
            if run == "placement" {
                let (source, wanted) = (source.clone(), wanted.clone());
                return tokio::task::spawn_blocking(move || {
                    source
                        .reconcile(&wanted.iter().collect::<Vec<_>>())
                        .is_empty()
                })
                .await
                .unwrap();
            }
            let reply = consumer
                .internal(Some(&entorhinal), run, params.clone())
                .await
                .unwrap();
            match run {
                CHECK_OP => reply["ok"] == true,
                _ => reply["github_skills"].as_array().unwrap().len() == NAMES.len(),
            }
        };
        assert!(!go().await, "{run}");
        assert_eq!(requests.load(Ordering::SeqCst), 1, "{run}: a failed try");
        assert_eq!(archives_left(), 0, "{run}");

        // The next run downloads again, so nothing outlives the run before it.
        fails.store(false, Ordering::SeqCst);
        source.move_clock_forward(Duration::from_secs(5 * 60));
        assert!(go().await, "{run}");
        assert_eq!(requests.load(Ordering::SeqCst), 2, "{run}");
        assert_eq!(archives_left(), 0, "{run}");
        for entry in &wanted {
            assert!(source.cached(entry).is_some(), "{run}");
        }
    }
}

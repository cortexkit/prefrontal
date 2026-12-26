use crate::catalog_blob::CatalogWire;
use crate::catalog_consumer::CatalogConsumer;
use crate::catalog_generation::{CatalogPin, CatalogRefusal};
use crate::catalog_github_skill::test_computer::*;
use serde_json::{json, Value};
use std::fs;
use std::sync::{Arc, Mutex};

struct InstallWire(Mutex<Value>);

#[async_trait::async_trait]
impl CatalogWire for InstallWire {
    async fn call(&self, method: &str, _: Value) -> Result<Vec<u8>, CatalogRefusal> {
        assert_eq!(method, crate::catalog_install::INSTALL_GENERATION_OP);
        Ok(serde_json::to_vec(&json!({"result": self.0.lock().unwrap().clone()})).unwrap())
    }
}

fn target(pins: &[&CatalogPin], generation: u64, status: Value) -> Value {
    json!({"generation": generation, "ready": [], "active": {
        "target": "install", "state": "active", "generation_id": generation.to_string(),
        "closure": pins, "pin_digest": "fixture", "pinned_status": status},
        "locked": pins.iter().map(|pin| json!({"name": pin.name, "incarnation": "fixture"}))
            .collect::<Vec<_>>()})
}

#[tokio::test]
async fn an_install_update_block_and_removal_reach_the_folder() {
    let computer = Computer::new("skill-package-follow");
    let first = computer.simple("1.0.0");
    let next = computer.package(
        PACKAGE,
        "1.1.0",
        &[
            ("SKILL.md", 0o644, SKILL.as_bytes()),
            ("notes.md", 0o644, b"new\n"),
        ],
    );
    let wire = Arc::new(InstallWire(Mutex::new(target(&[&first], 1, json!([])))));
    let consumer = CatalogConsumer::new(wire.clone(), computer.cache.clone());
    consumer.read_install_target().await.unwrap();
    assert!(computer.text().ends_with("Version 1.0.0\n"));
    assert_eq!(
        consumer.installed_packages().skill_title(PACKAGE),
        Some("Folder check")
    );

    // A folder the person deleted comes back without a change to the install set.
    fs::remove_dir_all(computer.folder()).unwrap();
    consumer.read_install_target().await.unwrap();
    assert!(computer.text().ends_with("Version 1.0.0\n"));

    // An update waits while a file of the person's lies in the folder.
    let own_file = computer.folder().join("mine.md");
    fs::write(&own_file, b"mine\n").unwrap();
    *wire.0.lock().unwrap() = target(&[&next], 2, json!([]));
    consumer.read_install_target().await.unwrap();
    assert!(computer.text().ends_with("Version 1.0.0\n"));
    let installed = consumer.installed_packages();
    let failure = installed.skill_placement_failure(PACKAGE).unwrap();
    assert_eq!(failure.code, "skill_placement_conflict");
    assert_eq!(failure.detail["reason"], "folder_changed");

    fs::remove_file(own_file).unwrap();
    consumer.read_install_target().await.unwrap();
    assert!(consumer
        .installed_packages()
        .skill_placement_failure(PACKAGE)
        .is_none());
    assert_eq!(computer.text(), SKILL);
    assert!(computer.folder().join("notes.md").is_file());

    // Withdrawn stays; a revoked version loses its folder while it's still locked.
    for (state, stays) in [("withdrawn", true), ("revoked", false)] {
        let status =
            json!([{"name": PACKAGE, "version": "1.1.0", "state": state, "reason": "Fixture"}]);
        *wire.0.lock().unwrap() = target(&[&next], 3, status);
        consumer.read_install_target().await.unwrap();
        assert_eq!(computer.folder().exists(), stays, "{state}");
    }

    *wire.0.lock().unwrap() = target(&[&first], 4, json!([]));
    consumer.read_install_target().await.unwrap();
    assert!(computer.folder().exists());
    *wire.0.lock().unwrap() = json!({"generation":5,"locked":[],"ready":[],"active":null});
    consumer.read_install_target().await.unwrap();
    assert!(!computer.folder().exists());
    assert!(computer.others().is_empty());
}

#[tokio::test]
async fn a_private_persona_that_names_a_replaced_reference_has_its_dependency() {
    let computer = Computer::new("skill-package-private-persona");
    let package = computer.simple("1.0.0");
    let entry = computer.github(REFERENCE, SKILL);
    let github = CatalogPin {
        name: REFERENCE.into(),
        version: entry.commit().into(),
        manifest_sha256: String::new(),
        archive_sha256: String::new(),
        publisher_fingerprint: String::new(),
        publisher: None,
        github: Some(entry.clone()),
        ..package.clone()
    };
    let wire = Arc::new(InstallWire(Mutex::new(target(&[&github], 1, json!([])))));
    let consumer = CatalogConsumer::new(wire.clone(), computer.cache.clone());
    consumer.read_install_target().await.unwrap();
    let persona = crate::persona::private::compile(
        &crate::persona::private::AuthoredLayer {
            slug: "replaced-reference".into(),
            title: "Replaced reference".into(),
            summary: "A private persona with one GitHub skill".into(),
            prompt: "Check folders.\n".into(),
            body: json!({"prompt":"PROMPT.md","capabilities":[],"flows":[],"skills":[
                {"skill":REFERENCE,"commit":entry.commit(),"content_sha256":entry.content_sha256(),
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

    *wire.0.lock().unwrap() = target(&[&github, &package], 2, json!([]));
    consumer.read_install_target().await.unwrap();
    let installed = consumer.installed_packages();
    assert_eq!(
        installed.replaced_skills().collect::<Vec<_>>(),
        [(REFERENCE, PACKAGE)]
    );
    crate::persona::private::verify_dependencies(&persona, &installed).unwrap();
}

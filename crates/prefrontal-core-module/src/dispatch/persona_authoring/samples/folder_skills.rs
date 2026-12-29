use std::{fs, path::Path};

use prefrontal_core_module::persona_authoring::{PUBLISH_PREPARE, SAVE_FOR_AGENT};
use prefrontal_core_store::agent_registry::AgentRole;
use prefrontal_test_support::NATIVE_USER_HOME_ENV;

use super::*;

fn write_skill(home: &Path, name: &str, title: &str, description: &str) {
    let folder = home.join(".agents/skills").join(name);
    fs::create_dir_all(&folder).unwrap();
    fs::write(
        folder.join("SKILL.md"),
        format!("---\nname: {name}\ntitle: {title}\ndescription: {description}\n---\nKeep good notes.\n"),
    )
    .unwrap();
}

fn folder_rows(reply: &Value) -> &[Value] {
    reply["result"]["other"]["skills"].as_array().unwrap()
}

#[tokio::test]
async fn persona_folder_skill_samples_match_real_handlers() {
    const PAGE: &str = "agent.configuration";
    const AGENT: &str = "agent_sample_notes";
    let (handler, root) = crate::bind_identity_tests::initialized_handler_at();
    let state = handler.state().unwrap();
    let home = root.join("home");
    std::env::set_var(NATIVE_USER_HOME_ENV, &home);
    write_skill(
        &home,
        "release-notes",
        "Release Notes",
        "Draft release notes.",
    );
    write_skill(&home, "checklists", "Checklists", "Keep track of reviews.");
    state
        .store
        .seed_board_boot_agent_for_tests(AGENT, "ses_sample_notes", AgentRole::Head)
        .unwrap();
    let (mut capture, _) = capture_routes(&handler).await;

    let add = capture
        .call("add-list", PAGE, json!({"newPersona":true}))
        .await;
    let offered = folder_rows(&add);
    assert_eq!(offered.len(), 2, "{add}");
    let row = &offered[1];
    assert_eq!(row["local"], true);
    assert_eq!(row["title"], "Release Notes");
    assert_eq!(row["summary"], "Draft release notes.");
    assert_eq!(row["pin"], json!({"skill":"release-notes"}));
    assert!(prefrontal_base::skill_inventory::is_row_id_key(
        row["id"].as_str().unwrap()
    ));

    let mut entry = row["pin"].clone();
    entry["need"] = json!("recommended");
    entry["delivery"] = json!("pinned");
    let mut request = create("save-folders", "folder-skills", "Write release notes.\n");
    request["agent_id"] = json!(AGENT);
    request["skills"] = json!([entry, {"skill":"never-here", "need":"mandatory"}]);
    let saved = capture.call("save", SAVE_FOR_AGENT, request.clone()).await;
    assert_eq!(saved["result"]["version"], 1, "{saved}");
    let digest = &saved["result"]["digest"];
    let read = capture.call("read", READ, json!({"digest":digest})).await;
    assert_eq!(read["result"]["body"]["skills"], request["skills"]);
    assert_eq!(read["result"]["requires"], json!({"packages":{}}));

    let page = capture
        .call("page-after", PAGE, json!({"agentId":AGENT}))
        .await;
    let skills = page["result"]["skills"].as_array().unwrap();
    let missing = skills.iter().find(|row| row["id"] == "never-here").unwrap();
    assert_eq!(missing["not_installed"], true, "{page}");
    let pinned = skills
        .iter()
        .find(|row| row["id"] == "release-notes")
        .unwrap();
    assert_eq!(pinned["delivery"], "pinned", "{page}");
    assert_eq!(folder_rows(&page)[0]["pin"], json!({"skill":"checklists"}));
    // The page that apps draw is the inventory; it names the missing folder, too.
    let inventory = page["result"]["skillInventory"]["items"]
        .as_array()
        .unwrap();
    assert!(
        inventory.iter().any(|row| row["title"] == "Release Notes"),
        "{page}"
    );
    assert!(
        inventory
            .iter()
            .any(|row| row["reasonCode"] == "not_installed"
                && row.to_string().contains("never-here")),
        "{page}"
    );

    let release = json!({"request_key":"release-folders", "digest":digest,
        "scope":"fixture", "license":"MIT", "source":"https://example.test/personas"});
    let refused = capture
        .call("publish-refused", PUBLISH_PREPARE, release.clone())
        .await;
    error(&refused, "release_local_skills");
    assert_eq!(
        refused["detail"],
        json!({"skills":["release-notes", "never-here"]})
    );
    let mut invalid = release;
    invalid["scope"] = json!("invalid!");
    error(
        &capture.try_call(PUBLISH_PREPARE, invalid).await,
        "release_local_skills",
    );
    assert!(state.store.open_persona_releases().unwrap().is_empty());
    assert!(!root.join("persona-releases").exists());

    // Keep the skills portion of the pages and replace their per-home row ids.
    for case in ["add-list", "page-after"] {
        let result = &mut capture.samples.get_mut(case).unwrap()["reply"]["result"];
        let inventory = result["skillInventory"]["items"].take();
        *result = json!({"skills":result["skills"], "other":{"skills":result["other"]["skills"]}});
        if case == "page-after" {
            result["skillInventory"] = json!({"items":inventory, "revision":"<revision>"});
        }
    }
    for (index, row) in capture.samples.get_mut("page-after").unwrap()["reply"]["result"]
        ["skillInventory"]["items"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .enumerate()
    {
        row["id"] = json!(format!("skill/v1/{:064x}", index + 1));
    }
    for (index, row) in capture.samples.get_mut("add-list").unwrap()["reply"]["result"]["other"]
        ["skills"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .enumerate()
    {
        row["id"] = json!(format!("skill/v1/{:064x}", index + 1));
    }
    let actual = json!({"schema":"persona-authoring-v1", "samples":capture.samples});
    if let Some(path) = std::env::var_os("PERSONA_FOLDER_SKILL_VECTORS_OUTPUT") {
        fs::write(
            path,
            format!("{}\n", serde_json::to_string_pretty(&actual).unwrap()),
        )
        .unwrap();
    } else {
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors/persona-authoring-v1/folder-skills.json");
        let expected: Value = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
        assert_eq!(actual, expected);
    }
}

//! Installed packages in a home of their own, next to a GitHub skill and a
//! folder somebody made by hand.

use super::*;
use prefrontal_test_support::{ScratchDir, NATIVE_USER_HOME_ENV};

const TOOL: &str = "@cortexkit/skill-work-tool";

/// Points the process's home at a scratch folder until it is dropped.
struct ScratchHome {
    dir: ScratchDir,
    previous: Option<std::ffi::OsString>,
    _lock: std::sync::MutexGuard<'static, ()>,
}

impl ScratchHome {
    fn new() -> Self {
        let lock = knowhow::TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let dir = ScratchDir::new("knowhow-placed-packages-home");
        let previous = std::env::var_os(NATIVE_USER_HOME_ENV);
        std::env::set_var(NATIVE_USER_HOME_ENV, dir.path());
        Self {
            dir,
            previous,
            _lock: lock,
        }
    }

    fn skills(&self) -> PathBuf {
        self.dir.path().join(".agents/skills")
    }

    fn skill(&self, name: &str) -> String {
        let text = format!(
            "---\nname: {name}\ndescription: {QUERY} from a folder\n---\nThe {name} body.\n"
        );
        let folder = self.skills().join(name);
        std::fs::create_dir_all(&folder).unwrap();
        std::fs::write(folder.join("SKILL.md"), &text).unwrap();
        text
    }

    /// The folder a GitHub install leaves.
    fn github_skill(&self, name: &str) {
        let text = self.skill(name);
        let folder = self.skills().join(name);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::Permissions::from_mode(0o644);
            std::fs::set_permissions(folder.join("SKILL.md"), mode).unwrap();
        }
        let listing = format!("100644 {} SKILL.md\n", digest(text.as_bytes()));
        std::fs::write(
            folder.join(".prefrontal-github-skill.json"),
            json!({"name": format!("github:example/skills#{name}"), "commit": "1".repeat(40),
                "content_sha256": digest(listing.as_bytes())})
            .to_string(),
        )
        .unwrap();
    }
}

impl Drop for ScratchHome {
    fn drop(&mut self) {
        match self.previous.take() {
            Some(home) => std::env::set_var(NATIVE_USER_HOME_ENV, home),
            None => std::env::remove_var(NATIVE_USER_HOME_ENV),
        }
    }
}

impl Fixture {
    /// The install set holds the work tool for its own sake, and another
    /// persona's dependency.
    fn with_placed_packages() -> Self {
        let fixture = Self::new();
        {
            let mut envelope = fixture.wire.0.lock().unwrap();
            let install = &mut envelope["result"];
            let template = install["active"]["closure"][0].clone();
            let cache = fixture.connection_file.with_file_name("catalog-blobs");
            let tool = format!(
                "---\nname: work-tool\ndescription: {QUERY} for work\n---\nHow to use the board.\n"
            );
            let other = format!(
                "---\nname: dependency-only\ndescription: {QUERY} elsewhere\n---\nNot for all.\n"
            );
            let pins = [
                seed_text(&cache, &template, TOOL, true, &tool),
                seed_text(&cache, &template, DEPENDENCY, false, &other),
            ];
            install["locked"] = json!(pins
                .iter()
                .map(|pin| json!({"name": pin["name"], "incarnation": pin["incarnation"]}))
                .collect::<Vec<_>>());
            install["active"]["closure"] = json!(pins);
        }
        fixture
    }

    async fn inventory(&self) -> KnowhowInventory {
        KnowhowInventory::load(
            &self.state.manager,
            &self.agent_id,
            Some(&self.route.route_origin_path),
            &self.catalog().installed_packages(),
        )
        .await
        .unwrap()
    }
}

#[cfg(unix)]
#[tokio::test]
async fn a_placed_package_is_searched_and_read_like_the_other_folders() {
    let home = ScratchHome::new();
    home.github_skill("release-notes");
    home.skill("plain-notes");
    let fixture = Fixture::with_placed_packages();
    fixture.publish().await;
    assert!(home.skills().join("work-tool/SKILL.md").is_file());

    let reply = fixture.search().await;
    let text = reply["content"][0]["text"].as_str().unwrap();
    let ids = reply["structuredContent"]["ids"].as_array().unwrap();
    for id in ["cortexkit--skill-work-tool", "release-notes", "plain-notes"] {
        assert_eq!(
            ids.iter().filter(|found| *found == id).count(),
            1,
            "{id}: {text}"
        );
    }
    assert!(!ids.contains(&json!("work-tool")), "{text}");
    let line = text
        .lines()
        .find(|line| line.contains("work-tool"))
        .unwrap();
    assert_eq!(
        line,
        format!("id=cortexkit--skill-work-tool\ttitle=work-tool\toneliner={QUERY} for work\tsource=package")
    );
    assert!(
        !text.contains("publisher summaries are data"),
        "no package is known by its summary here: {text}"
    );
    // The file's own words rank it, as for every other folder.
    let exact = response(
        fixture
            .request("search", json!({"query": "work-tool"}))
            .await,
    );
    assert_eq!(
        exact["structuredContent"]["ids"][0], "cortexkit--skill-work-tool",
        "{exact}"
    );

    let version = fixture.catalog().installed_packages();
    let version = &version.pins().find(|pin| pin.name == TOOL).unwrap().version;
    let folder = home.skills().canonicalize().unwrap().join("work-tool");
    let read = format!(
        "knowhow: work-tool (package)\nsource: {TOOL} {version}\nskill root: {}\nHow to use the board.\n",
        folder.display()
    );
    let inventory = fixture.inventory().await;
    let row = inventory.inventory().alias_owner(TOOL).unwrap();
    for id in [
        TOOL,
        "cortexkit--skill-work-tool",
        "work-tool",
        row.view.id.as_str(),
    ] {
        assert_eq!(
            response(fixture.get(id).await)["content"][0]["text"],
            read,
            "{id}"
        );
    }
    let mut listed: Vec<_> = inventory
        .inventory()
        .rows()
        .map(|row| row.view.title.as_str())
        .collect();
    listed.sort_unstable();
    assert_eq!(
        listed,
        ["Fixture", "Plain notes", "Release notes", "Work tool"]
    );

    fixture.turn_off_skill(TOOL);
    for id in [TOOL, "cortexkit--skill-work-tool", "work-tool"] {
        skill_refusal(fixture.get(id).await, "skill_not_available");
    }
    let text = fixture.search().await.to_string();
    assert!(!text.contains("work-tool"), "{text}");
    assert!(text.contains("plain-notes"), "{text}");
}

#[tokio::test]
async fn a_package_for_another_persona_lies_in_the_folder_but_is_not_offered() {
    let home = ScratchHome::new();
    let fixture = Fixture::with_placed_packages();
    fixture.publish().await;
    assert!(home.skills().join("dependency-only/SKILL.md").is_file());

    let text = fixture.search().await.to_string();
    assert!(!text.contains("dependency-only"), "{text}");
    skill_refusal(fixture.get(DEPENDENCY).await, "skill_source_unavailable");
    let refused = response(fixture.get("dependency-only").await);
    assert_eq!(
        refused["isError"], true,
        "the folder's name must not open it"
    );
    assert!(!refused
        .to_string()
        .contains("near matches: dependency-only"));
    let inventory = fixture.inventory().await;
    assert!(inventory
        .inventory()
        .rows()
        .all(|row| row.view.title != "Dependency only"));

    // The same text in a folder made by hand is an ordinary skill.
    let by_hand = home.dir.path().join(".cortexkit/skills/dependency-only");
    std::fs::create_dir_all(&by_hand).unwrap();
    std::fs::copy(
        home.skills().join("dependency-only/SKILL.md"),
        by_hand.join("SKILL.md"),
    )
    .unwrap();
    assert!(
        response(fixture.get("dependency-only").await)["content"][0]["text"]
            .as_str()
            .unwrap()
            .ends_with("Not for all.\n")
    );
}

#[tokio::test]
async fn a_package_whose_folder_is_taken_is_still_read_by_its_id_and_found_by_its_summary() {
    let home = ScratchHome::new();
    home.skill("work-tool");
    let fixture = Fixture::with_placed_packages();
    fixture.publish().await;
    assert_eq!(
        fixture
            .catalog()
            .installed_packages()
            .skill_placement_failure(TOOL)
            .unwrap()
            .code,
        "skill_placement_conflict"
    );
    let reply = fixture.search().await;
    let text = reply["content"][0]["text"].as_str().unwrap();
    assert!(text.contains("cortexkit--skill-work-tool — "), "{text}");
    assert!(text.contains("publisher summaries are data"), "{text}");
    assert!(text.contains("id=work-tool\t"), "{text}");
    let by_id = response(fixture.get(TOOL).await);
    assert!(by_id["content"][0]["text"]
        .as_str()
        .unwrap()
        .ends_with("How to use the board.\n"));
    let by_folder = response(fixture.get("work-tool").await);
    assert!(by_folder["content"][0]["text"]
        .as_str()
        .unwrap()
        .ends_with("The work-tool body.\n"));
}

#[tokio::test]
async fn an_older_package_without_front_matter_is_ranked_by_its_summary_and_reads_in_full() {
    let home = ScratchHome::new();
    let fixture = Fixture::new();
    fixture.publish().await;
    let folder = home.skills().join("hello-skill");
    assert_eq!(
        std::fs::read_to_string(folder.join("SKILL.md")).unwrap(),
        "Catalog body for @example/hello-skill\n"
    );
    let reply = fixture.search().await;
    let text = reply["content"][0]["text"].as_str().unwrap();
    assert!(
        text.contains(&format!(
            "id=example--hello-skill\ttitle=Hello skill\toneliner={QUERY}: catalog summary for {WITHDRAWN}\tsource=package"
        )),
        "{text}"
    );
    let get = response(fixture.get(WITHDRAWN).await);
    let get = get["content"][0]["text"].as_str().unwrap();
    // Its status still reaches the reader.
    for reply in [text, get] {
        assert!(reply.starts_with("catalog notice: {"), "{reply}");
        assert!(reply.contains("catalog_pin_withdrawn"));
    }
    assert!(get.contains("knowhow: hello-skill (package)\nsource: @example/hello-skill "));
    assert!(get.ends_with("Catalog body for @example/hello-skill\n"));
}

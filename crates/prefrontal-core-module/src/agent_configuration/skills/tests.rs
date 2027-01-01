use std::cell::Cell;
use std::fs;
use std::rc::Rc;

use prefrontal_base::persona::manifest::{PersonaNeed, PersonaSkill, SkillDelivery};
use prefrontal_base::skill_inventory::{Delivery, Lookup, ReasonCode, PIN_LIMIT};
use prefrontal_core_store::agent_configuration::{
    ApplyAgentConfiguration, ConfigurationActor, ConfigurationDelivery, ConfigurationItemChange,
    ConfigurationItemKind,
};
use prefrontal_test_support::ScratchDir;

use super::*;
use crate::agent_configuration::{
    model, test_support, tests::seed_head, ChangeRequest, ReadRequest,
};

fn apply(
    runtime: &ManagerRuntime,
    agent: &str,
    rev: i64,
    changes: &[ConfigurationItemChange],
) -> i64 {
    runtime
        .store
        .apply_agent_configuration(ApplyAgentConfiguration {
            agent_id: agent,
            persona_id: prefrontal_base::persona::catalog::loader::DEFAULT_HEAD_PERSONA,
            persona_incarnation: None,
            expected_revision: rev,
            updated_at_ms: rev + 1,
            updated_by: ConfigurationActor::Person,
            request_key: &format!("choice-{rev}"),
            changes,
        })
        .unwrap()
        .revision
}

fn reopen(runtime: &ManagerRuntime) -> prefrontal_core_store::AlfonsoCoreStore {
    let desc = prefrontal_core_store::dev_descriptor(
        "alfonso-mgr-test",
        runtime.core_ctx.sqlite_path.to_string_lossy().to_string(),
    );
    prefrontal_core_store::AlfonsoCoreStore::open_read_only(&desc).unwrap()
}

#[cfg(unix)]
fn marked(home: &Path, name: &str, title: &str) -> (String, PathBuf) {
    use prefrontal_base::catalog_blob::digest;
    use std::os::unix::fs::PermissionsExt;
    let path = home.join(SKILL_DIRS[0]).join(name);
    fs::create_dir_all(&path).unwrap();
    let text = format!("---\nname: {name}\ntitle: {title}\ndescription: Synthetic description\n---\nSynthetic body\n");
    fs::write(path.join("SKILL.md"), &text).unwrap();
    fs::set_permissions(path.join("SKILL.md"), fs::Permissions::from_mode(0o644)).unwrap();
    let listing = format!("100644 {} SKILL.md\n", digest(text.as_bytes()));
    let reference = format!("github:example/skills#{name}");
    fs::write(path.join(".prefrontal-github-skill.json"), json!({
        "name": reference, "commit": "1".repeat(40), "content_sha256": digest(listing.as_bytes()),
    }).to_string()).unwrap();
    (reference, path)
}

fn policy(id: &str, need: PersonaNeed, default_delivery: SkillDelivery) -> PersonaSkill {
    PersonaSkill {
        skill: id.to_owned(),
        need,
        default_delivery,
    }
}

#[test]
fn private_persona_folder_skills_follow_the_live_files() {
    use prefrontal_base::knowhow::{read_resolved_file, ResolvedSearch};
    use prefrontal_base::persona::private;

    let root = ScratchDir::new("private-persona-folder-skills");
    let home = root.path().join("home");
    let project = root.path().join("project");
    let write = |root: &Path, dir: &str, id: &str, title: &str, body: &str| {
        let folder = root.join(dir).join(id);
        fs::create_dir_all(&folder).unwrap();
        fs::write(
            folder.join("SKILL.md"),
            format!("---\nname: {id}\ntitle: {title}\ndescription: A notes skill\n---\n{body}\n"),
        )
        .unwrap();
        folder
    };
    let pinned = write(&home, SKILL_DIRS[0], "notes", "Home Notes", "Home body");
    write(&home, SKILL_DIRS[1], "notes", "Older Notes", "Older body");
    write(
        &home,
        SKILL_DIRS[0],
        "research",
        "Research",
        "Searchable body",
    );
    write(
        &project,
        SKILL_DIRS[0],
        "brief",
        "Brief",
        "Project-only body",
    );
    let cache = BlobCache::new(root.path().join("blobs"));
    let package = private::compile(
        &private::AuthoredLayer {
            slug: "notes".into(),
            title: "Notes".into(),
            summary: "Keep notes.".into(),
            prompt: "Keep a record of the work.".into(),
            requires: None,
            body: json!({"prompt":"prompt.md", "capabilities":[], "flows":[], "skills":[
                {"skill":"notes", "need":"recommended", "delivery":"pinned"},
                {"skill":"research", "need":"optional", "delivery":"search"},
                {"skill":"brief", "need":"mandatory"},
            ]}),
        },
        &InstalledPackages::default(),
        &cache,
    )
    .unwrap()
    .checked_package()
    .unwrap();
    let lists = persona::from_revision(&private::revision(&package).unwrap().payload).unwrap();

    let discover_now = || discover(Some(&project), Some(&home), Some(&cache));
    let home_offers = discover_now().home_folders();
    assert_eq!(
        home_offers.get("notes"),
        Some(&pinned.parent().unwrap().canonicalize().unwrap())
    );
    assert!(!home_offers.contains_key("brief"));
    let inventory = || resolve_local(None, discover_now(), vec![], &lists, &[]);
    let pins = |resolved: &Inventory| {
        model::Inventory::default()
            .head_selection_using_skills(&lists, &[], Some(resolved))
            .unwrap()
            .pinned_skills
    };
    let at_home = inventory();
    assert_eq!(
        pins(&at_home),
        BTreeMap::from([
            ("brief".to_owned(), "Brief\nA notes skill.".to_owned()),
            ("notes".to_owned(), "Home Notes\nA notes skill.".to_owned())
        ])
    );
    assert!(
        matches!(at_home.lookup("research"), Lookup::Visible(row) if row.view.effective == Some(Delivery::Search))
    );
    assert!(
        ResolvedSearch::new(&at_home, &BTreeSet::new(), "research", vec![])
            .has_exact_id_hit("research")
    );

    let project_notes = write(
        &project,
        SKILL_DIRS[0],
        "notes",
        "Project Notes",
        "Project body",
    );
    let with_project = inventory();
    assert_eq!(
        pins(&with_project)["notes"],
        "Project Notes\nA notes skill."
    );
    let Lookup::Visible(row) = with_project.lookup("notes") else {
        panic!("project skill is not visible")
    };
    assert!(read_resolved_file(row).unwrap().ends_with("Project body\n"));

    let gone = project_notes.with_file_name("moved-notes");
    fs::rename(&project_notes, &gone).unwrap();
    fs::remove_dir_all(&pinned).unwrap();
    fs::remove_dir_all(home.join(SKILL_DIRS[1]).join("notes")).unwrap();
    let missing = inventory();
    assert!(!pins(&missing).contains_key("notes"));
    assert!(missing
        .rows()
        .any(|row| missing.reference_for(row) == "notes"
            && row.view.reason_code == Some(ReasonCode::NotInstalled)));

    fs::rename(gone, project_notes).unwrap();
    write(
        &project,
        SKILL_DIRS[0],
        "notes",
        "New Project Notes",
        "Updated body",
    );
    let returned = inventory();
    assert_eq!(
        pins(&returned)["notes"],
        "New Project Notes\nA notes skill."
    );
    let Lookup::Visible(row) = returned.lookup("notes") else {
        panic!("restored skill is not visible")
    };
    assert!(read_resolved_file(row).unwrap().ends_with("Updated body\n"));
}

#[cfg(unix)]
#[test]
fn recommends_two_verified_folders_and_renders_only_permitted_pins() {
    let home = ScratchDir::new("skill-inventory-github-prompt");
    let (first, _) = marked(home.path(), "release-notes", "Release Notes");
    let (second, _) = marked(home.path(), "review-notes", "Review Notes");
    let mut lists = PersonaLists {
        skills: vec![
            policy(&first, PersonaNeed::Recommended, SkillDelivery::Search),
            policy(&second, PersonaNeed::Recommended, SkillDelivery::Search),
        ],
        ..Default::default()
    };
    let resolve = |lists: &PersonaLists, stored: &[AgentConfigurationItem], packages| {
        resolve_local(
            None,
            discover(None, Some(home.path()), None),
            packages,
            lists,
            stored,
        )
    };
    let prompt = |lists: &PersonaLists, resolved: &Inventory| {
        let selection = model::Inventory::default()
            .head_selection_using_skills(lists, &[], Some(resolved))
            .unwrap();
        let mut text = String::new();
        selection.append_pins(&mut text);
        text
    };
    let installed = resolve(&lists, &[], vec![]);
    assert_eq!(installed.rows().count(), 2);
    let response = view::inventory(&installed, None, false, false);
    let rows = response["items"].as_array().unwrap();
    assert_eq!(rows[0]["title"], "Release Notes");
    assert_eq!(rows[1]["title"], "Review Notes");
    assert_eq!(rows[0]["source"]["label"], "example · Shared folder");
    assert_eq!(
        response["unavailableSources"][0]["reason"],
        "Some plugin skills couldn't be loaded from Service Connections, so they may be missing."
    );
    for (name, reference, title) in [
        ("release-notes", &first, "Release Notes"),
        ("review-notes", &second, "Review Notes"),
    ] {
        let Lookup::Visible(row) = installed.lookup(reference) else {
            panic!("missing verified row: {reference}")
        };
        assert_eq!(row.view.title, title);
        assert_eq!(row.view.effective, Some(Delivery::Search));
        assert_eq!(installed.alias_owner(name).unwrap().view.id, row.view.id);
    }
    assert!(prompt(&lists, &installed).is_empty());
    let id = installed
        .alias_owner(&first)
        .unwrap()
        .view
        .id
        .as_str()
        .to_owned();
    let choice = |delivery| choices::item(ConfigurationItemKind::Skill, id.clone(), delivery);
    let off = resolve(&lists, &[choice(Delivery::Off)], vec![]);
    assert!(matches!(off.lookup(&first), Lookup::Off));
    assert!(matches!(off.lookup("release-notes"), Lookup::Off));
    assert!(prompt(&lists, &off).is_empty());
    let pinned = resolve(&lists, &[choice(Delivery::Pinned)], vec![]);
    assert!(
        prompt(&lists, &pinned).contains("Read knowhow(id=\"release-notes\") before such work.")
    );
    assert!(prompt(&lists, &resolve(&lists, &[], vec![])).is_empty());

    lists.skills[0].need = PersonaNeed::Mandatory;
    lists.skills[0].default_delivery = SkillDelivery::Pinned;
    let inherited = resolve(&lists, &[choice(Delivery::Off)], vec![]);
    assert!(prompt(&lists, &inherited).is_empty());
    let pin = |applied| {
        view::inventory(&inherited, None, applied, applied)["items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["id"] == id)
            .unwrap()["pinState"]
            .clone()
    };
    assert_eq!(pin(false), "unknown");
    assert_eq!(pin(true), "present");
    lists.explicit_skills.insert(first.clone());
    let mandatory = resolve(&lists, &[choice(Delivery::Off)], vec![]);
    assert!(prompt(&lists, &mandatory).contains("Release Notes"));

    let mut catalog = Vec::new();
    for index in 0..=PIN_LIMIT {
        let name = format!("@example/package-{index:03}");
        lists.skills.push(policy(
            &name,
            PersonaNeed::Recommended,
            SkillDelivery::Pinned,
        ));
        catalog.push(PackagePin::Member {
            member: PackageMember {
                package: name,
                member_key: "skill".into(),
            },
            installation: PackageInstallation::Installed {
                revision: PackageRevision {
                    version: "1".into(),
                    manifest_sha256: "manifest".into(),
                    archive_sha256: "archive".into(),
                },
                metadata: SkillMetadata::default(),
                display: VerifiedDisplay::default(),
            },
        });
    }
    let full = resolve(&lists, &[], catalog);
    let overflow = full.alias_owner("@example/package-200").unwrap();
    assert_eq!(overflow.view.reason_code, Some(ReasonCode::PinLimit));
    assert_eq!(overflow.view.effective, Some(Delivery::Search));
    let text = prompt(&lists, &full);
    assert_eq!(text.matches("knowhow(id=").count(), PIN_LIMIT + 1);
    assert!(!text.contains("@example/package-200"));
    assert!(text.contains("Release Notes"));
}

#[cfg(unix)]
#[test]
fn canonical_save_atomically_retires_only_verified_conflicting_aliases() {
    let runtime = crate::manager_runtime::tests::runtime();
    let home = ScratchDir::new("skill-inventory-migration");
    let (reference, folder) = marked(home.path(), "release-notes", "Release Notes");
    let project = home.path().join("project");
    let control = project.join(SKILL_DIRS[0]).join("release-notes");
    fs::create_dir_all(&control).unwrap();
    fs::write(
        control.join("SKILL.md"),
        "---\nname: release-notes\ndescription: Different source\n---\n",
    )
    .unwrap();
    let package = "@example/release-notes";
    let lists = PersonaLists {
        skills: vec![policy(
            &reference,
            PersonaNeed::Recommended,
            SkillDelivery::Search,
        )],
        ..Default::default()
    };
    let resolve = |stored: &[AgentConfigurationItem]| {
        resolve_local(
            None,
            discover(Some(&project), Some(home.path()), None),
            vec![PackagePin::Github {
                package: package.into(),
                reference: GithubReference::new(&reference).unwrap(),
            }],
            &lists,
            stored,
        )
    };
    let pristine = resolve(&[]);
    assert_eq!(pristine.rows().count(), 2);
    let id = pristine.alias_owner(package).unwrap().view.id.clone();
    assert_eq!(pristine.alias_owner(&reference).unwrap().view.id, id);
    let other = pristine
        .alias_owner("release-notes")
        .unwrap()
        .view
        .id
        .as_str()
        .to_owned();
    assert_ne!(other, id.as_str());
    let set = |key: &str, delivery| {
        ConfigurationItemChange::Set(choices::item(
            ConfigurationItemKind::Skill,
            key.into(),
            delivery,
        ))
    };
    let seeds = [
        set(&reference, Delivery::Off),
        set(package, Delivery::Pinned),
        set(&other, Delivery::Search),
        set("release-notes", Delivery::Pinned),
    ];
    {
        let agent = seed_head(&runtime);
        let requested = Some(Delivery::Off);
        assert_eq!(apply(&runtime, &agent, 0, &seeds), 1);
        let saved = runtime.store.agent_configuration(&agent).unwrap().unwrap();
        let before = resolve(&saved.items);
        let row = before.row(id.as_str()).unwrap();
        assert_eq!(row.view.saved_override, Some(Delivery::Off));
        assert_eq!(row.view.reason_code, Some(ReasonCode::ConflictingChoices));
        assert!(
            choices::canonical_change(before.row(&other).unwrap(), Some(Delivery::Search))
                .is_empty()
        );
        let changes = choices::canonical_change(row, requested);
        assert_eq!(changes.len(), 3);
        assert_eq!(apply(&runtime, &agent, 1, &changes), 2);
        let saved = reopen(&runtime)
            .agent_configuration(&agent)
            .unwrap()
            .unwrap();
        assert_eq!(saved.items.len(), 3);
        let off = saved
            .items
            .iter()
            .find(|item| item.item_id == id.as_str())
            .unwrap();
        assert!(!off.checked);
        assert_eq!(off.delivery, None);
        assert!(saved.items.iter().any(|item| item.item_id == other));
        assert!(saved
            .items
            .iter()
            .any(|item| item.item_id == "release-notes"));
        let after = resolve(&saved.items);
        let row = after.row(id.as_str()).unwrap();
        assert!(choices::canonical_change(row, requested).is_empty());
        assert_eq!(saved.revision, 2);

        // Reset a row that still has legacy choices, not just a canonical choice.
        let mut migrating = seeds.to_vec();
        migrating.push(ConfigurationItemChange::Remove {
            kind: ConfigurationItemKind::Skill,
            item_id: id.as_str().into(),
        });
        assert_eq!(apply(&runtime, &agent, 2, &migrating), 3);
        let saved = runtime.store.agent_configuration(&agent).unwrap().unwrap();
        let resolved = resolve(&saved.items);
        let reset = choices::canonical_change(resolved.row(id.as_str()).unwrap(), None);
        assert_eq!(reset.len(), 2);
        assert_eq!(apply(&runtime, &agent, 3, &reset), 4);
        let reopened = reopen(&runtime)
            .agent_configuration(&agent)
            .unwrap()
            .unwrap();
        assert_eq!(reopened.items.len(), 2);
        assert_eq!(
            resolve(&reopened.items)
                .row(id.as_str())
                .unwrap()
                .view
                .effective,
            Some(Delivery::Search)
        );

        // A stale marker cannot make the alias find a different origin, even
        // though its canonical row and saved choice are retained.
        assert_eq!(
            apply(&runtime, &agent, 4, &[set(id.as_str(), Delivery::Off)]),
            5
        );
        fs::write(folder.join("stray.txt"), "not in the marker").unwrap();
        let saved = runtime.store.agent_configuration(&agent).unwrap().unwrap();
        let stale = resolve(&saved.items);
        assert!(matches!(stale.lookup(package), Lookup::SourceUnavailable));
        let row = stale.row(id.as_str()).unwrap();
        assert_eq!(row.view.saved_override, Some(Delivery::Off));
        assert_eq!(row.view.reason_code, Some(ReasonCode::NotInstalled));
    }
}

#[tokio::test]
async fn matched_guide_legacy_write_migrates_without_grant_and_revocation_exposes_no_choice() {
    const PACKAGE: &str = "@local/plugin-teamdocs";
    const TAG: &str = "plugin:local.teamdocs/v1";
    let runtime = crate::manager_runtime::tests::runtime();
    let _persona = test_support::use_configuration_fixture(true);
    runtime
        .store
        .reconcile_catalog_selections(Default::default(), 0)
        .unwrap();
    let granted = Rc::new(Cell::new(true));
    let guides = Rc::new(Cell::new(1usize));
    let lists = Rc::new(Cell::new(0usize));
    let outage = Rc::new(Cell::new(None::<&'static str>));
    let unread = Rc::new(Cell::new(None::<&'static str>));
    let changing = Rc::new(Cell::new(false));
    let _transport = test_support::use_plugin_fixture({
        let (granted, guides, lists) = (granted.clone(), guides.clone(), lists.clone());
        let (outage, unread, changing) = (outage.clone(), unread.clone(), changing.clone());
        move |request| {
            if request["method"].as_str() == outage.get() {
                return Err("fixture outage".into());
            }
            Ok(match request["method"].as_str().unwrap() {
                "plugin_access.list" => {
                    json!({"result":{"plugins":[{"package": PACKAGE, "tag": TAG, "title":"Synthetic guide", "state": if granted.get() {"granted"} else {"none"}}]}})
                }
                "plugin_access.get" => {
                    json!({"result":{"state": if granted.get() {"granted"} else {"none"}}})
                }
                "plugin_skills.list" => {
                    lists.set(lists.get() + 1);
                    if changing.get() {
                        crate::plugin_access::mark_changed(
                            request["params"]["agent_id"].as_str().unwrap(),
                        );
                    }
                    let count = if granted.get() { guides.get() } else { 0 };
                    let rows = (0..count).map(|index| json!({"id":format!("producer-guide-{index}"), "name":"guide", "title":"Synthetic guide", "description":"Example", "guide":true, "source":{"kind":"plugin_package", "package": PACKAGE, "plugin_title":"Synthetic plugin"}})).collect::<Vec<_>>();
                    let unread = unread.get().map(|package| json!({"kind":"plugin_package", "package": package, "reason_code":"source_unavailable"}));
                    json!({"result":{"revision": format!("fixture-{count}"), "skills": rows, "unavailable_sources": Vec::from_iter(unread)}})
                }
                method => panic!("a skill delivery must not call {method}"),
            })
        }
    });
    let agent = seed_head(&runtime);
    let root = ScratchDir::new("skill-inventory-guides");
    let row = runtime.store.get_agent_row(&agent).unwrap().unwrap();
    let installed = runtime.installed_packages();
    let configured = persona::configured(&runtime.store, &row, &installed, None).unwrap();
    assert!(runtime
        .resolve_plugin_pins(&agent, &configured, &installed, None, root.path())
        .await
        .unwrap()
        .is_empty());
    assert_eq!(
        lists.get(),
        0,
        "an unpinned plan need not contact Service Connections"
    );
    let configure = |rev, key| {
        serde_json::from_value::<ChangeRequest>(json!({"agentId":agent, "expectedRevision":rev, "requestKey":key, "changes":[{"kind":"plugin", "id":PACKAGE, "delivery":"pinned"}]})).unwrap()
    };
    for count in [0, 2] {
        guides.set(count);
        let error = runtime
            .configure_agent(configure(0, format!("rejected-{count}")))
            .await
            .unwrap_err();
        assert_eq!(error.code, "skill_source_unavailable");
        assert!(runtime.store.agent_configuration(&agent).unwrap().is_none());
    }
    guides.set(1);
    assert_eq!(
        runtime
            .configure_agent(configure(0, "pinned".into()))
            .await
            .unwrap()
            .revision,
        1
    );
    assert_eq!(lists.get(), 3, "one skill listing per edit");
    let key = "tool-plugin-local-teamdocs-v1".to_owned();
    let mut applied = runtime
        .capture_head_plan_input(&agent, root.path())
        .unwrap()
        .unwrap()
        .guard
        .signature;
    applied
        .plugin_pins
        .insert(key.clone(), "Synthetic guide".into());
    // Seed an already applied guide pin without starting a runner.
    rusqlite::Connection::open(&runtime.core_ctx.sqlite_path)
        .unwrap()
        .execute(
            "INSERT INTO catalog_plan_applied (agent_id, signature_json) VALUES (?1, ?2)",
            rusqlite::params![agent, serde_json::to_string(&applied).unwrap()],
        )
        .unwrap();
    let binding = RunnerHeadBinding {
        agent_id: agent.clone(),
        runner_module: "fixture".into(),
        harness: "opencode".into(),
        native_session: "fixture".into(),
        project_root: root.path().to_string_lossy().into_owned(),
        model: Value::Null,
        plan: json!({}),
        plan_identity: "fixture".into(),
        host_started_at_ms: Some(1),
        adopted_at_ms: Some(1),
    };
    for method in ["plugin_skills.list", "plugin_access.list"] {
        outage.set(Some(method));
        // Not hearing from Service Connections isn't a change.
        runtime.mark_changed_catalog_plan(&binding).await.unwrap();
        assert!(!runtime.store.catalog_plan_is_pending(&agent).unwrap());
        let error = runtime
            .configure_agent(configure(1, format!("outage-{method}")))
            .await
            .unwrap_err();
        assert_eq!(error.code, "skill_source_unavailable");
        outage.set(None);
        runtime.mark_changed_catalog_plan(&binding).await.unwrap();
        assert!(!runtime.store.catalog_plan_is_pending(&agent).unwrap());
        assert_eq!(
            runtime.store.applied_catalog_plan(&agent).unwrap(),
            Some(applied.clone())
        );
    }

    // A list read while the grant changes may be the old one, so a guide that is
    // missing from it isn't proof that the guide is gone.
    guides.set(0);
    changing.set(true);
    let error = runtime
        .mark_changed_catalog_plan(&binding)
        .await
        .unwrap_err();
    assert_eq!(error.code, "plugin_delivery_unavailable");
    assert!(!runtime.store.catalog_plan_is_pending(&agent).unwrap());
    changing.set(false);

    // While the guide's own package can't be read, its pin stays as applied.
    // With another package unread, the missing guide is really gone.
    guides.set(0);
    for (package, pin_stays) in [(PACKAGE, true), ("@local/plugin-other", false)] {
        unread.set(Some(package));
        runtime.mark_changed_catalog_plan(&binding).await.unwrap();
        assert_eq!(
            !runtime.store.catalog_plan_is_pending(&agent).unwrap(),
            pin_stays,
            "{package}"
        );
    }
    // A change is handed to the Fonso at once, not with its next hourly pass.
    assert!(runtime
        .take_runner_head_recompose_requests_for_test()
        .contains(&agent));
    unread.set(None);
    guides.set(1);
    runtime.mark_changed_catalog_plan(&binding).await.unwrap();
    assert!(!runtime.store.catalog_plan_is_pending(&agent).unwrap());
    assert!(!runtime
        .take_runner_head_recompose_requests_for_test()
        .contains(&agent));
    let read = runtime
        .read_agent_configuration(ReadRequest {
            agent_id: agent.clone(),
        })
        .await
        .unwrap();
    assert!(read["skillInventory"]["revision"].is_string());
    assert!(read.get("skillInventoryRevision").is_none());
    assert_eq!(read["plugins"][0]["delivery"], "pinned");
    let row = runtime.store.get_agent_row(&agent).unwrap().unwrap();
    let saved = runtime.store.agent_configuration(&agent).unwrap().unwrap();
    let installed = runtime.installed_packages();
    let configured = persona::configured(&runtime.store, &row, &installed, Some(&saved)).unwrap();
    let ResolvedSkills {
        inventory: resolved,
        unread_plugins,
        ..
    } = runtime
        .resolved_skills(&row, None, &installed, &configured.lists, &saved.items)
        .await;
    assert_eq!(
        unread_plugins,
        Some(UnreadPlugins::Packages(Default::default()))
    );
    let guide = resolved.alias_owner(&key).unwrap();
    assert_eq!(guide.view.saved_override, Some(Delivery::Pinned));
    let update = serde_json::from_value(json!({
        "agentId":agent, "expectedRevision":1, "requestKey":"migrate-guide",
        "skillInventoryRevision": read["skillInventory"]["revision"],
        "changes":[{"kind":"skill", "id":guide.view.id, "delivery":"pinned"}],
    }))
    .unwrap();
    assert_eq!(runtime.configure_agent(update).await.unwrap().revision, 2);
    let reloaded = reopen(&runtime)
        .agent_configuration(&agent)
        .unwrap()
        .unwrap();
    assert_eq!(reloaded.items.len(), 1);
    assert_eq!(reloaded.items[0].kind, ConfigurationItemKind::Skill);
    assert_eq!(reloaded.items[0].item_id, guide.view.id.as_str());
    assert!(reloaded.items[0].checked);
    assert_eq!(
        reloaded.items[0].delivery,
        Some(ConfigurationDelivery::Pinned)
    );
    assert!(granted.get());
    granted.set(false);
    let read = runtime
        .read_agent_configuration(ReadRequest {
            agent_id: agent.clone(),
        })
        .await
        .unwrap();
    assert!(read["skillInventory"]["items"]
        .as_array()
        .unwrap()
        .iter()
        .all(|row| row["id"] != guide.view.id.as_str()));
    assert_eq!(read["plugins"][0]["delivery"], "search");
    assert_eq!(
        runtime
            .store
            .agent_configuration(&agent)
            .unwrap()
            .unwrap()
            .items,
        reloaded.items
    );
    granted.set(true);
    let read = runtime
        .read_agent_configuration(ReadRequest {
            agent_id: agent.clone(),
        })
        .await
        .unwrap();
    assert_eq!(read["plugins"][0]["delivery"], "pinned");
    let update = serde_json::from_value(json!({
        "agentId":agent, "expectedRevision":2, "requestKey":"legacy-after-migration",
        "changes":[{"kind":"plugin", "id":PACKAGE, "delivery":"search"}],
    }))
    .unwrap();
    assert_eq!(runtime.configure_agent(update).await.unwrap().revision, 3);
    let saved = runtime.store.agent_configuration(&agent).unwrap().unwrap();
    assert_eq!(saved.items.len(), 1);
    assert_eq!(saved.items[0].kind, ConfigurationItemKind::Skill);
    assert_eq!(saved.items[0].item_id, guide.view.id.as_str());
    assert_eq!(saved.items[0].delivery, Some(ConfigurationDelivery::Search));
}

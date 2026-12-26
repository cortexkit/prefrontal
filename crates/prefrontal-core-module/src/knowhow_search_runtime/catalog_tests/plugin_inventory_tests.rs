use super::*;
use prefrontal_core_module::agent_configuration::{
    plugin_access_wake, skill_watch_counters, test_support::use_plugin_fixture,
};
use prefrontal_core_module::bus::event_readers::EventReader;
use std::{cell::Cell, rc::Rc};

const PACKAGE: &str = "@cortexkit/plugin-notion";
const PRODUCER: &str = "producer-notion-member";

#[tokio::test]
async fn invalidation_during_bundled_fetch_discards_even_a_verified_reply() {
    use futures_util::FutureExt;
    let fixture = Fixture::new();
    let manager = fixture.state.manager.clone();
    let agent = fixture.agent_id.clone();
    let calls = Rc::new(Cell::new((0, 0)));
    let seen = calls.clone();
    let _plugins = use_plugin_fixture(move |request| {
        let (lists, reads) = seen.get();
        match request["method"].as_str() {
            Some("plugin_access.list") => Ok(json!({"result":{"plugins":[]}})),
            Some("plugin_skills.list") => {
                seen.set((lists + 1, reads));
                Ok(plugin_listing(vec![plugin_row(
                    PACKAGE,
                    PRODUCER,
                    "Fixture knowhow",
                    false,
                )]))
            }
            Some("plugin_skills.read") => {
                seen.set((lists, reads + 1));
                let event =
                    serde_json::to_vec(&json!({"agent_id":agent,"revision":"revoked"})).unwrap();
                manager
                    .plugin_skills_changed(&event)
                    .now_or_never()
                    .unwrap()
                    .unwrap();
                Ok(plugin_file(PACKAGE, "This reply must not publish."))
            }
            _ => panic!("unexpected plugin request: {request}"),
        }
    });
    let found = fixture.search().await;
    let id = found["structuredContent"]["ids"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .find(|id| prefrontal_base::skill_inventory::is_row_id_key(id))
        .unwrap();
    assert_eq!(calls.replace((0, 0)), (1, 0));
    skill_refusal(fixture.get(id).await, "skill_inventory_stale");
    assert_eq!(calls.get(), (1, 1));
}

#[tokio::test]
async fn stale_bundled_fetch_retries_once_only_while_the_same_row_is_visible() {
    for (finish, expected) in [
        ("ok", (2, 2)),
        ("stale", (2, 2)),
        ("gone", (2, 1)),
        ("off", (2, 1)),
    ] {
        let fixture = Rc::new(Fixture::new());
        let calls = Rc::new(Cell::new((0, 0)));
        let counts = calls.clone();
        let row_id = Rc::new(std::cell::OnceCell::<String>::new());
        let active_id = row_id.clone();
        let owner = fixture.clone();
        let _plugins = use_plugin_fixture(move |request| {
            assert_eq!(request["params"]["agent_id"], owner.agent_id);
            let (lists, reads) = counts.get();
            match request["method"].as_str() {
                Some("plugin_access.list") => Ok(json!({"result":{"plugins":[]}})),
                Some("plugin_skills.list") => {
                    counts.set((lists + 1, reads));
                    if reads != 0 && finish == "off" {
                        owner.turn_off_skill(active_id.get().unwrap());
                    }
                    let mut listing = plugin_listing(if reads != 0 && finish == "gone" {
                        Vec::new()
                    } else {
                        vec![plugin_row(PACKAGE, PRODUCER, "Fixture knowhow", false)]
                    });
                    if reads != 0 {
                        listing["result"]["revision"] = json!("manifest-2");
                    }
                    Ok(listing)
                }
                Some("plugin_skills.read") => {
                    counts.set((lists, reads + 1));
                    assert_eq!(request["params"]["id"], PRODUCER);
                    assert_eq!(request["params"]["path"], "references/help.md");
                    assert_eq!(
                        request["params"]["revision"],
                        if reads == 0 {
                            "manifest-1"
                        } else {
                            "manifest-2"
                        }
                    );
                    Ok(if reads != 0 && finish == "ok" {
                        plugin_file(PACKAGE, "Second revision only.")
                    } else {
                        json!({"error":{"code":"skill_inventory_stale", "message":"Inventory is changing."}})
                    })
                }
                _ => panic!("unexpected plugin request: {request}"),
            }
        });
        let found = fixture.search().await;
        let id = found["structuredContent"]["ids"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(Value::as_str)
            .find(|id| prefrontal_base::skill_inventory::is_row_id_key(id))
            .unwrap();
        row_id.set(id.to_owned()).unwrap();
        assert_eq!(calls.replace((0, 0)), (1, 0));
        let outcome = fixture
            .request(
                "get",
                json!({
                    "id": id, "path": "references/help.md", "agent_id": "some-other-agent"
                }),
            )
            .await;
        if finish == "ok" {
            assert_eq!(
                response(outcome)["content"][0]["text"],
                "Second revision only."
            );
        } else {
            skill_refusal(outcome, "skill_inventory_stale");
        }
        assert_eq!(calls.get(), expected, "{finish}");
    }
}

#[tokio::test]
async fn plugin_row_ids_never_fall_back_to_local_names_and_regrant_reuses_the_choice() {
    let fixture = Fixture::new();
    let root = fixture.route.route_origin_path.clone();
    for basename in ["same-name", PRODUCER] {
        let folder = root.join(".agents/skills").join(basename);
        std::fs::create_dir_all(&folder).unwrap();
        std::fs::write(
            folder.join("SKILL.md"),
            format!("---\nname: {basename}\ndescription: Local fixture\n---\nLocal content."),
        )
        .unwrap();
    }
    let available = Rc::new(Cell::new(true));
    let granted = available.clone();
    let reads = Rc::new(Cell::new(0));
    let counter = reads.clone();
    let _plugins = use_plugin_fixture(move |request| match request["method"].as_str() {
        Some("plugin_access.list") => Ok(json!({"result":{"plugins":[]}})),
        Some("plugin_skills.list") if granted.get() => Ok(plugin_listing(vec![plugin_row(
            PACKAGE,
            PRODUCER,
            "Bundled workspace",
            false,
        )])),
        Some("plugin_skills.list") => Err("fixture listing unavailable".into()),
        Some("plugin_skills.read") => {
            counter.set(counter.get() + 1);
            Ok(plugin_file(PACKAGE, "Bundled content."))
        }
        _ => panic!("unexpected plugin request: {request}"),
    });
    let found = fixture.search().await;
    let id = found["structuredContent"]["ids"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .find(|id| prefrontal_base::skill_inventory::is_row_id_key(id))
        .unwrap();
    assert_eq!(
        response(fixture.get(id).await)["content"][0]["text"],
        "Bundled content."
    );
    fixture.turn_off_skill(id);
    skill_refusal(fixture.get(id).await, "skill_not_available");
    available.set(false);
    skill_refusal(fixture.get(id).await, "skill_source_unavailable");
    let installed = fixture.catalog().installed_packages();
    let inventory = KnowhowInventory::load(
        &fixture.state.manager,
        &fixture.agent_id,
        Some(&root),
        &installed,
    )
    .await
    .unwrap();
    assert!(inventory.inventory().row(id).is_none());
    assert!(inventory.inventory().unavailable_sources.contains(
        &prefrontal_base::skill_inventory::UnavailableSource::new(
            prefrontal_base::skill_inventory::SourceKind::PluginPackage
        )
    ));
    for basename in ["same-name", PRODUCER] {
        assert!(response(fixture.get(basename).await)["content"][0]["text"]
            .as_str()
            .unwrap()
            .ends_with("Local content."));
        let local = inventory
            .inventory()
            .alias_owner(basename)
            .unwrap()
            .view
            .id
            .as_str();
        assert!(response(fixture.get(local).await)["content"][0]["text"]
            .as_str()
            .unwrap()
            .ends_with("Local content."));
    }
    available.set(true);
    skill_refusal(fixture.get(id).await, "skill_not_available");
    assert_eq!(reads.get(), 1);
}

/// An MCP server that the person added has no package with skill files, so its
/// listing names no guide. What the Fonso reads is written from the tools that
/// Service Connections serves for it.
#[tokio::test]
async fn a_server_the_person_added_is_explained_by_its_own_tools() {
    use prefrontal_core_module::agent_configuration::test_support::{
        use_head_tools_port, PlexusPluginCatalog,
    };
    use prefrontal_core_store::runner_head::RunnerHeadBinding;

    const PACKAGE: &str = "@local/plugin-example";
    const TAG: &str = "plugin:local.example/v1";
    const GUIDE: &str = "tool-plugin-local-example-v1";
    let recorded = plugin_codemode_v2_catalog()["reply"].to_string();
    assert!(recorded.contains("plugin:zeta/v1"));
    let reply = serde_json::from_str(&recorded.replace("plugin:zeta/v1", TAG)).unwrap();
    let mut fixture = Fixture::new();
    let plexus = PlexusPluginCatalog::new(reply);
    let mut manager = (*fixture.state.manager).clone();
    use_head_tools_port(&mut manager, plexus.clone());
    fixture.state.manager = Arc::new(manager);
    let store = &fixture.state.store;
    store
        .register_head_session_scope(&fixture.agent_id, 1)
        .unwrap();
    store
        .record_typed_runner_head_plan_mode(
            &RunnerHeadBinding {
                agent_id: fixture.agent_id.clone(),
                runner_module: "runner".into(),
                harness: "opencode".into(),
                native_session: fixture.route.session.clone(),
                project_root: fixture.route.route_origin_path.to_string_lossy().into(),
                model: json!({}),
                plan: json!({"system_text_items":[]}),
                plan_identity: "initial".into(),
                host_started_at_ms: None,
                adopted_at_ms: None,
            },
            false,
            1,
        )
        .unwrap();
    let listing = Rc::new(std::cell::RefCell::new(Ok(plugin_listing(Vec::new()))));
    let on = Rc::new(Cell::new(true));
    let (served, granted) = (listing.clone(), on.clone());
    let _plugins = use_plugin_fixture(move |request| {
        let state = if granted.get() { "granted" } else { "none" };
        match request["method"].as_str() {
            Some("plugin_access.list") => Ok(json!({"result":{"plugins":[
                {"package": PACKAGE, "tag": TAG, "state": state}
            ]}})),
            Some("plugin_access.get") => Ok(json!({"result":{"state": state}})),
            Some("plugin_skills.list") => served.borrow().clone(),
            _ => panic!("unexpected plugin request: {request}"),
        }
    });

    let text = response(fixture.get(GUIDE).await)["content"][0]["text"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(text.starts_with("# "), "{text}");
    assert!(text.contains("\n## "), "the guide names no tool: {text}");
    let found = response(fixture.request("search", json!({"query": GUIDE})).await);
    assert!(
        found["structuredContent"]["ids"]
            .as_array()
            .unwrap()
            .contains(&json!(GUIDE)),
        "{found}"
    );
    let reads = plexus.reads.lock().unwrap().len();
    assert_eq!(reads, 2, "one read for the guide and one for the search");

    // A listing that couldn't be read may hide the plugin's own guide.
    let mut hidden = plugin_listing(Vec::new());
    hidden["result"]["unavailable_sources"] = json!([
        {"kind": "plugin_package", "package": PACKAGE, "reason_code": "fixture"}
    ]);
    for unread in [Ok(hidden), Err("fixture listing unavailable".to_owned())] {
        *listing.borrow_mut() = unread;
        skill_refusal(fixture.get(GUIDE).await, "skill_source_unavailable");
    }
    *listing.borrow_mut() = Ok(plugin_listing(Vec::new()));
    on.set(false);
    skill_refusal(fixture.get(GUIDE).await, "skill_source_unavailable");
    assert_eq!(plexus.reads.lock().unwrap().len(), reads);
}

#[tokio::test]
async fn ranking_is_fenced_by_plugin_invalidation_but_not_by_local_observation() {
    use prefrontal_test_support::NATIVE_USER_HOME_ENV;
    let _guard = knowhow::TEST_ENV_LOCK.lock().unwrap();
    let home = prefrontal_test_support::ScratchDir::new("knowhow-ranking-shared-skills");
    struct RestoreHome(Option<std::ffi::OsString>);
    impl Drop for RestoreHome {
        fn drop(&mut self) {
            if let Some(home) = self.0.take() {
                std::env::set_var(NATIVE_USER_HOME_ENV, home);
            } else {
                std::env::remove_var(NATIVE_USER_HOME_ENV);
            }
        }
    }
    let _home = RestoreHome(std::env::var_os(NATIVE_USER_HOME_ENV));
    std::env::set_var(NATIVE_USER_HOME_ENV, home.path());

    let fixture = Fixture::new();
    let calls = Rc::new(Cell::new(0));
    let counter = calls.clone();
    let _plugins = use_plugin_fixture(move |request| match request["method"].as_str() {
        Some("plugin_access.list") => Ok(json!({"result":{"plugins":[]}})),
        Some("plugin_skills.list") => {
            counter.set(counter.get() + 1);
            Ok(plugin_listing(vec![plugin_row(
                PACKAGE,
                PRODUCER,
                "Fixture knowhow",
                false,
            )]))
        }
        _ => panic!("a search cannot read plugin bodies: {request}"),
    });
    let root = Some(fixture.route.route_origin_path.as_path());
    let installed = fixture.catalog().installed_packages();
    for invalidate in [false, true] {
        let snapshot =
            KnowhowInventory::load(&fixture.state.manager, &fixture.agent_id, root, &installed)
                .await
                .unwrap();
        let settings = ProviderSettings::Synapse;
        let search = knowhow::ResolvedSearch::new(
            snapshot.inventory(),
            &prefrontal_base::catalog_consumer::CatalogConsumer::searchable_skill_packages(
                &installed,
            ),
            QUERY,
            Vec::new(),
        );
        let fills = FillCoordinator::default();
        let resolver =
            SearchResolver::new(fixture.state.store.clone(), &fills).with_resolved_skills(&search);
        let params = json!({"query": QUERY});
        let started = tokio::sync::Notify::new();
        let resume = tokio::sync::Notify::new();
        let rank = async {
            let result = resolve_search(
                &params,
                root,
                None,
                pending(),
                resolver,
                settings,
                (
                    || async {
                        started.notify_one();
                        resume.notified().await;
                        None
                    },
                    || None,
                ),
            )
            .await;
            inventory::publish(
                Some(&snapshot),
                &fixture.state,
                search_outcome(result, &params),
            )
        };
        let interleave = async {
            started.notified().await;
            if invalidate {
                fixture
                    .state
                    .manager
                    .plugin_skills_changed(
                        &serde_json::to_vec(&json!({
                            "agent_id": fixture.agent_id, "revision": "manifest-2"
                        }))
                        .unwrap(),
                    )
                    .await
                    .unwrap();
            } else {
                let mut wake = plugin_access_wake();
                let counters = skill_watch_counters(&fixture.agent_id);
                let bundle = home.path().join(".agents/skills/new-shared");
                std::fs::create_dir_all(&bundle).unwrap();
                std::fs::write(
                    bundle.join("SKILL.md"),
                    "---\nname: Just discovered\ndescription: A shared fixture\n---\nBody.",
                )
                .unwrap();
                let reply = fixture.search().await;
                assert!(reply["structuredContent"]["ids"]
                    .as_array()
                    .unwrap()
                    .contains(&json!("new-shared")));
                assert!(wake.has_changed().unwrap());
                wake.borrow_and_update();
                assert_eq!(
                    skill_watch_counters(&fixture.agent_id),
                    (counters.0, counters.1 + 1, counters.2)
                );
            }
            resume.notify_one();
        };
        let (outcome, ()) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            tokio::join!(rank, interleave)
        })
        .await
        .unwrap();
        if invalidate {
            skill_refusal(outcome, "skill_inventory_stale");
        } else {
            assert!(response(outcome)["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains("source=plugin_package"));
        }
    }
    assert_eq!(calls.get(), 3);
}

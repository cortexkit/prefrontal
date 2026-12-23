use prefrontal_base::catalog_install::InstalledPackages;
use prefrontal_core_store::agent_configuration::{
    AgentConfigurationItem, ConfigurationDelivery, ConfigurationItemChange, ConfigurationItemKind,
};
use prefrontal_core_store::agent_registry::{
    AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
};

use super::*;

pub(super) const MEDIA_PROVIDER: &str = "colliculus";
pub(super) const MEDIA: &str = "colliculus:media/v1";
pub(super) const IMAGE_GENERATE: &str = "colliculus:image.generate/v1";
pub(super) const MEDIA_TOOLS: [&str; 7] = [
    "generate_image",
    "media_models",
    "generate_video",
    "generate_speech",
    "transcribe_audio",
    "media_task",
    "media_cancel",
];
pub(super) const IMAGE_TOOLS: [&str; 4] = [
    "generate_image",
    "media_models",
    "media_task",
    "media_cancel",
];

/// The skills knowhow resolves for this Fonso from its saved choices.
fn knowhow_skills(
    runtime: &ManagerRuntime,
    agent_id: &str,
    installed: &InstalledPackages,
) -> prefrontal_base::skill_inventory::Inventory {
    let stored = runtime.store.agent_configuration(agent_id).unwrap();
    let (agent, configured) = knowhow_persona(&runtime.store, agent_id, installed, stored.as_ref())
        .unwrap()
        .unwrap();
    local_knowhow_inventory(&runtime.store, &agent, installed, &configured, &stored).unwrap()
}

pub(super) fn media_tools() -> Vec<cortexkit_role_tool_provider::catalog::CatalogTool> {
    use cortexkit_role_tool_provider::{catalog, CallMode};

    MEDIA_TOOLS
        .into_iter()
        .map(|name| {
            let schema = json!({"type":"object"});
            let tags = [MEDIA]
                .into_iter()
                .chain(IMAGE_TOOLS.contains(&name).then_some(IMAGE_GENERATE));
            catalog::CatalogTool::new(name, catalog::schema_digest(&schema).unwrap(), 1, schema)
                .with_capabilities(tags.map(str::to_owned).collect())
                .with_modes(vec![CallMode::Classic, CallMode::Codemode])
        })
        .collect()
}

pub(super) fn media_catalog(tools: Value) -> Value {
    let guide = json!({"title":"Sample text", "summary":"Sample text", "guide":"Sample text"});
    json!({"tools":tools,"capability_guides":{(MEDIA):guide,(IMAGE_GENERATE):guide}})
}

#[tokio::test]
async fn plugin_access_switches_are_rejected_even_with_a_valid_plugin_id() {
    let request = |change| {
        json!({
            "agentId": "agent", "expectedRevision": 0, "requestKey": "key",
            "changes": [change],
        })
    };
    for checked in [true, false] {
        for change in [
            json!({"kind": "plugin", "itemId": "package", "checked": checked}),
            json!({"kind": "unknown", "id": "package", "checked": checked}),
        ] {
            assert!(serde_json::from_value::<ChangeRequest>(request(change)).is_err());
        }
        let runtime = crate::manager_runtime::tests::runtime();
        let id = seed_head(&runtime);
        let _catalog = super::test_support::use_configuration_fixture(true);
        let _access = super::test_support::use_plugin_fixture(|request| {
            panic!("a switch attempt must not reach Plexus: {request}")
        });
        let refused = runtime.configure_agent(serde_json::from_value(json!({
            "agentId": id, "expectedRevision": 0, "requestKey": "key",
            "changes": [{"kind":"plugin","id":"@local/plugin-fixture","checked":checked,"delivery":"pinned"}],
        })).unwrap()).await.unwrap_err();
        assert_eq!(refused.code, "invalid_params");
    }
}

pub(super) fn seed_head(runtime: &ManagerRuntime) -> String {
    seed_head_at(runtime, None)
}

pub(super) fn seed_head_at(runtime: &ManagerRuntime, project: Option<&std::path::Path>) -> String {
    let machine = runtime.store.ensure_local_machine_binding().unwrap();
    let (harness, address) = if let Some(project_root) = project {
        (
            ResidenceHarness::OpenCode2,
            json!({"project_root": project_root}),
        )
    } else {
        (
            ResidenceHarness::OpenCode,
            json!({"server": "configured-server", "session": "ses_configured", "version": 1}),
        )
    };
    runtime
        .store
        .create_agent_row(&CreateAgentRow {
            name: "Configured head".into(),
            tag: "configured".into(),
            role: AgentRole::Head,
            project_id: Some("project-configured".into()),
            workspace_id: None,
            persona_ref: None,
            residence: AgentResidence {
                machine_id: machine.machine_id,
                harness,
                address_json: address.to_string(),
                epoch: 0,
                state: ResidenceState::Live,
            },
            created_at_ms: 1,
        })
        .unwrap()
        .agent_id
}

fn skill(id: &str) -> ConfigurationItemChange {
    ConfigurationItemChange::Set(AgentConfigurationItem {
        kind: ConfigurationItemKind::Skill,
        item_id: id.into(),
        incarnation: None,
        checked: true,
        delivery: Some(ConfigurationDelivery::Pinned),
        served_by: None,
        unticked_tools: None,
        settings: None,
    })
}

#[test]
fn file_skill_off_uses_saved_choices_not_optional_defaults() {
    use prefrontal_base::skill_inventory::Lookup;

    let _fixture = test_support::use_configuration_fixture(true);
    let runtime = crate::manager_runtime::tests::runtime();
    let root = prefrontal_test_support::ScratchDir::new("configuration-file-choices");
    for name in ["fixture-notes", "fixture-extra", "fixture-skill"] {
        let bundle = root.path().join(".agents/skills").join(name);
        std::fs::create_dir_all(&bundle).unwrap();
        std::fs::write(
            bundle.join("SKILL.md"),
            format!("---\nname: {name}\ndescription: Fixture skill\n---\n"),
        )
        .unwrap();
    }
    let agent_id = seed_head_at(&runtime, Some(root.path()));
    let installed = test_support::installed_packages().unwrap();
    let configured = persona::catalog(
        prefrontal_base::persona::catalog::loader::DEFAULT_HEAD_PERSONA,
        &installed,
    )
    .unwrap()
    .unwrap();
    let (persona, lists) = (configured.persona, configured.lists);
    let inventory = test_support::inventory(&lists).unwrap();
    let before = knowhow_skills(&runtime, &agent_id, &installed);
    for name in ["fixture-notes", "fixture-extra", "fixture-skill"] {
        assert!(
            matches!(before.lookup(name), Lookup::Visible(_)),
            "{name}: the optional default is not an explicit off"
        );
    }

    let requested: Vec<RequestedChange> = serde_json::from_value(json!([
        {"kind": "skill", "id": "fixture-notes", "checked": false},
        {"kind": "skill", "id": "fixture-extra", "checked": false}
    ]))
    .unwrap();
    let mut changes = inventory.validate(&lists, &[], &requested).unwrap();
    // An old unchecked row does not override the configured persona's mandatory skill.
    let ConfigurationItemChange::Set(mut mandatory) = skill("fixture-skill") else {
        unreachable!();
    };
    mandatory.checked = false;
    changes.push(ConfigurationItemChange::Set(mandatory));
    runtime
        .store
        .apply_agent_configuration(ApplyAgentConfiguration {
            agent_id: &agent_id,
            persona_id: &persona.id,
            persona_incarnation: None,
            expected_revision: 0,
            updated_at_ms: 1,
            updated_by: ConfigurationActor::Person,
            request_key: "file-skill-off",
            changes: &changes,
        })
        .unwrap();

    let after = knowhow_skills(&runtime, &agent_id, &installed);
    for name in ["fixture-notes", "fixture-extra"] {
        assert!(matches!(after.lookup(name), Lookup::Off), "{name}");
    }
    assert!(matches!(after.lookup("fixture-skill"), Lookup::Visible(_)));
}

#[cfg(unix)]
#[test]
fn off_choices_survive_incomplete_and_symlinked_file_listings() {
    use prefrontal_base::skill_inventory::{Lookup, SourceKind, UnavailableSource};
    use std::{fs, os::unix::fs::symlink};
    let _fixture = test_support::use_configuration_fixture(true);
    let runtime = crate::manager_runtime::tests::runtime();
    let root = prefrontal_test_support::ScratchDir::new("configuration-symlinked-and-incomplete");
    let agent_id = seed_head_at(&runtime, Some(root.path()));
    let bundles = root.path().join(".agents/skills");
    let linked = root.path().join("linked-bundle");
    fs::create_dir_all(&linked).unwrap();
    fs::write(
        linked.join("SKILL.md"),
        "---\nname: linked-notes\ndescription: Linked fixture\n---\n",
    )
    .unwrap();
    fs::create_dir_all(bundles.join("unreadable-notes/SKILL.md")).unwrap();
    symlink(linked, bundles.join("linked-notes")).unwrap();
    let installed = test_support::installed_packages().unwrap();
    let inventory = knowhow_skills(&runtime, &agent_id, &installed);
    let Lookup::Visible(row) = inventory.lookup("linked-notes") else {
        panic!("the shared scan must admit symlinked skill directories");
    };
    assert!(inventory
        .unavailable_sources
        .contains(&UnavailableSource::new(SourceKind::Project)));
    let off = |id: &str| {
        ConfigurationItemChange::Set(skills::choices::item(
            ConfigurationItemKind::Skill,
            id.to_owned(),
            prefrontal_base::skill_inventory::Delivery::Off,
        ))
    };
    runtime
        .store
        .apply_agent_configuration(ApplyAgentConfiguration {
            agent_id: &agent_id,
            persona_id: prefrontal_base::persona::catalog::loader::DEFAULT_HEAD_PERSONA,
            persona_incarnation: None,
            expected_revision: 0,
            updated_at_ms: 2,
            updated_by: ConfigurationActor::Person,
            request_key: "mask-unreadable-and-linked",
            changes: &[off(row.view.id.as_str()), off("unreadable-notes")],
        })
        .unwrap();
    let inventory = knowhow_skills(&runtime, &agent_id, &installed);
    assert!(
        matches!(inventory.lookup("linked-notes"), Lookup::Off),
        "a canonical Off masks the symlink's bare name"
    );
    assert!(!matches!(
        inventory.lookup("unreadable-notes"),
        Lookup::Visible(_)
    ));
    let recovered = bundles.join("unreadable-notes/SKILL.md");
    fs::remove_dir(&recovered).unwrap();
    fs::write(
        &recovered,
        "---\nname: unreadable-notes\ndescription: Readable again\n---\n",
    )
    .unwrap();
    let inventory = knowhow_skills(&runtime, &agent_id, &installed);
    assert!(
        matches!(inventory.lookup("unreadable-notes"), Lookup::Off),
        "an old saved Off applies again once its skill can be read"
    );
}

#[test]
fn catalog_rebuild_waits_for_the_first_applied_read() {
    let runtime = crate::manager_runtime::tests::runtime();
    let agent_id = seed_head(&runtime);
    let root = prefrontal_test_support::ScratchDir::new("catalog-rebuild-first-read");
    runtime
        .store
        .apply_agent_configuration(ApplyAgentConfiguration {
            agent_id: &agent_id,
            persona_id: "alfonso",
            persona_incarnation: None,
            expected_revision: 0,
            updated_at_ms: 1,
            updated_by: ConfigurationActor::Person,
            request_key: "pin-skill",
            changes: &[skill("@example/standalone")],
        })
        .unwrap();

    let error = runtime
        .capture_head_plan_input(&agent_id, root.path())
        .err()
        .expect("catalog plan must wait for the first successful read");
    assert_eq!(error.code, "persona_not_ready");
    assert!(runtime
        .store
        .runner_head_binding(&agent_id)
        .unwrap()
        .is_none());
    assert!(runtime
        .store
        .active_persona_revision(&format!("agent:{agent_id}"))
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn an_unready_catalog_persona_reads_no_version_or_lists_and_refuses_changes() {
    let _fixture = test_support::use_configuration_fixture(true);
    let runtime = crate::manager_runtime::tests::runtime();
    let agent_id = seed_head(&runtime);
    // Nothing is published, so the configured catalog persona isn't served.
    runtime
        .store
        .apply_agent_configuration(ApplyAgentConfiguration {
            agent_id: &agent_id,
            persona_id: "@example/persona",
            persona_incarnation: None,
            expected_revision: 0,
            updated_at_ms: 1,
            updated_by: ConfigurationActor::Person,
            request_key: "seed",
            changes: &[skill("fixture-extra"), skill("@example/standalone")],
        })
        .unwrap();

    let read = runtime
        .read_agent_configuration(ReadRequest {
            agent_id: agent_id.clone(),
        })
        .await
        .unwrap();
    assert_eq!(
        read["persona"],
        json!({"id": "@example/persona", "version": null})
    );
    for field in ["capabilities", "flows", "skills"] {
        assert_eq!(read[field], json!([]), "{field}");
    }
    assert_eq!(read["revision"], 1);
    let other: Vec<_> = read["other"]["skills"].as_array().unwrap().iter().collect();
    // Neither stored item has a discovered source, so neither appears in the reply.
    assert!(!other.iter().any(|row| row["id"] == "fixture-extra"));
    assert!(!other.iter().any(|row| row["id"] == "@example/standalone"));
    assert_eq!(
        runtime
            .store
            .agent_configuration(&agent_id)
            .unwrap()
            .unwrap()
            .items
            .len(),
        2
    );

    let refused = runtime
        .configure_agent(
            serde_json::from_value(json!({
                "agentId": agent_id,
                "expectedRevision": 1,
                "requestKey": "after-seed",
                "changes": [{"kind": "skill", "id": "fixture-extra", "delivery": "search"}],
            }))
            .unwrap(),
        )
        .await
        .unwrap_err();
    assert_eq!(refused.code, "persona_not_ready");
    let saved = runtime
        .store
        .agent_configuration(&agent_id)
        .unwrap()
        .unwrap();
    assert_eq!(saved.revision, 1);
    assert!(runtime
        .store
        .agent_configuration_outcome(&agent_id, "after-seed")
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn a_catalog_persona_preview_needs_a_served_package() {
    let _fixture = test_support::use_configuration_fixture(true);
    let runtime = crate::manager_runtime::tests::runtime();
    for id in ["@example/catalog-persona", "no-such-persona"] {
        let refused = runtime.read_persona_configuration(id).await.unwrap_err();
        assert_eq!(refused.code, "persona_not_found", "{id}");
        assert!(refused.detail.is_none(), "{id}");
    }
}

#[tokio::test]
async fn a_private_persona_reads_by_its_slot() {
    let _fixture = test_support::use_configuration_fixture(true);
    let runtime = crate::manager_runtime::tests::runtime();
    let saved = runtime
        .dispatch_persona_authoring(
            crate::persona_authoring::SAVE,
            json!({
                "request_key":"private-configuration", "slug":"config-notes",
                "title":"Config Notes", "summary":"Keeps notes.", "prompt":"Write notes.",
                "capabilities":[{"capability":"code.read/v1","need":"recommended","delivery":"direct"}],
                "skills":[], "flows":[], "options":[]
            }),
        )
        .unwrap();
    let digest = saved["digest"].as_str().unwrap();
    let read = runtime
        .read_persona_configuration(&format!("local:persona-config-notes@{digest}"))
        .await
        .unwrap();
    assert_eq!(
        read["persona"],
        json!({"id":"local:persona-config-notes", "version":digest, "title":"Config Notes"})
    );
    let tags = |group: &Value| {
        group
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row["tag"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>()
    };
    let listed = tags(&read["capabilities"]);
    let read_row = read["capabilities"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["tag"] == "code.read/v1")
        .unwrap_or_else(|| panic!("{read}"));
    assert_eq!(read_row["need"], "recommended");
    // The fixture serves web search, but this persona doesn't list it, so it
    // is offered under `other`.
    assert!(!listed.iter().any(|tag| tag == "web.search/v1"), "{read}");
    assert!(
        tags(&read["other"]["capabilities"])
            .iter()
            .any(|tag| tag == "web.search/v1"),
        "{read}"
    );
    assert!(read["other"]["flows"].is_array(), "{read}");
    assert!(read["other"]["skills"].is_array(), "{read}");

    for id in [
        format!("local:persona-config-notes@{}", "0".repeat(64)),
        format!("local:persona-someone-else@{digest}"),
        "local:persona-config-notes".to_owned(),
    ] {
        let refused = runtime.read_persona_configuration(&id).await.unwrap_err();
        assert_eq!(refused.code, "persona_not_found", "{id}");
        assert!(refused.detail.is_none(), "{id}");
    }
}

#[test]
fn the_writer_recheck_refuses_persona_material_that_stopped_serving() {
    let installed = InstalledPackages::default();
    let persona = Validated {
        material_key: Some("material".into()),
    };
    assert_eq!(
        persona.recheck(&installed, "@example/persona"),
        Err("configuration_changed")
    );
    let builtin = Validated { material_key: None };
    assert_eq!(builtin.recheck(&installed, "alfonso"), Ok(()));
}

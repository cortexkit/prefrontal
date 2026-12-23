//! Plugin skills for knowhow come from Plexus's catalog read on the Fonso's
//! own head scope: Plexus serves a plugin's tools only on a route stamped
//! with the Fonso that holds the grant.

use std::collections::BTreeSet;
use std::sync::Arc;

use prefrontal_base::knowhow::tool_skills::granted_plugin_skills;
use prefrontal_core_store::agent_registry::{
    AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
};
use serde_json::json;

use crate::agent_configuration::test_support::{
    plexus_plugin_catalog_sample, use_head_tools_port, PlexusPluginCatalog,
};
use crate::manager_runtime::ManagerRuntime;

/// A runtime whose provider catalog reads go to `port`, with one live head
/// Fonso whose session scope is registered. Returns the Fonso's agent id.
fn runtime_with_head(port: Arc<PlexusPluginCatalog>) -> (ManagerRuntime, String) {
    let mut runtime = (*crate::manager_runtime::tests::runtime()).clone();
    use_head_tools_port(&mut runtime, port);
    let machine = runtime.store.ensure_local_machine_binding().unwrap();
    let agent = runtime
        .store
        .create_agent_row(&CreateAgentRow {
            name: "Plugin knowhow".into(),
            tag: "plugin-knowhow".into(),
            role: AgentRole::Head,
            project_id: Some("project-plugin-knowhow".into()),
            workspace_id: None,
            persona_ref: None,
            residence: AgentResidence {
                machine_id: machine.machine_id,
                harness: ResidenceHarness::OpenCode,
                address_json: json!({"server": "s", "session": "ses_plugin_knowhow", "version": 1})
                    .to_string(),
                epoch: 0,
                state: ResidenceState::Live,
            },
            created_at_ms: 1,
        })
        .unwrap()
        .agent_id;
    runtime
        .store
        .register_head_session_scope(&agent, 1)
        .unwrap();
    (runtime, agent)
}

#[tokio::test]
async fn recorded_plugin_catalog_read_on_the_fonsos_head_scope_yields_each_granted_skill() {
    let sample = plexus_plugin_catalog_sample();
    let port = PlexusPluginCatalog::new(sample["reply"].clone());
    let (runtime, agent) = runtime_with_head(port.clone());
    let granted: BTreeSet<String> =
        serde_json::from_value(sample["request"]["arguments"]["params"]["tools"].clone()).unwrap();
    let scope = prefrontal_base::codemode_scope::head_preflight_scope(&runtime.store, &agent)
        .expect("a live head Fonso has a head scope");

    let catalog = runtime
        .core_ctx
        .head_tools
        .plugin_catalog(runtime.data_dir().unwrap(), &scope, &granted)
        .await
        .unwrap();
    let (skills, _) = granted_plugin_skills(&catalog, &granted);

    let titles: Vec<_> = skills.iter().map(|skill| skill.title.as_str()).collect();
    assert_eq!(titles, ["Alpha Documentation", "Zeta Workspace Search"]);
    assert!(
        skills[0].body.contains("alpha_docs_find_page"),
        "{}",
        skills[0].body
    );
    assert!(skills[1].body.contains("zeta_search"), "{}", skills[1].body);
    // One read, on the route stamped with this Fonso, asking for the
    // recorded preset and plugin selectors.
    let reads = port.reads.lock().unwrap();
    assert_eq!(reads.len(), 1);
    let (request, stamped) = &reads[0];
    assert_eq!(stamped.as_deref(), Some(agent.as_str()));
    assert_eq!(request["preset"], sample["request"]["arguments"]["preset"]);
    assert_eq!(
        request["params"]["tools"],
        sample["request"]["arguments"]["params"]["tools"]
    );
}

#[tokio::test]
async fn a_granted_tag_the_reply_does_not_serve_has_no_skill() {
    let sample = plexus_plugin_catalog_sample();
    let mut reply = sample["reply"].clone();
    reply["capability_guides"]
        .as_object_mut()
        .unwrap()
        .remove("plugin:zeta/v1");
    let (runtime, agent) = runtime_with_head(PlexusPluginCatalog::new(reply));
    let granted = BTreeSet::from(["plugin:alpha/v1".to_owned(), "plugin:zeta/v1".to_owned()]);
    let scope =
        prefrontal_base::codemode_scope::head_preflight_scope(&runtime.store, &agent).unwrap();

    let catalog = runtime
        .core_ctx
        .head_tools
        .plugin_catalog(runtime.data_dir().unwrap(), &scope, &granted)
        .await
        .unwrap();
    let (skills, _) = granted_plugin_skills(&catalog, &granted);

    let titles: Vec<_> = skills.iter().map(|skill| skill.title.as_str()).collect();
    assert_eq!(titles, ["Alpha Documentation"]);
}

/// Plugins the list shows granted but that grant no usable tag are named,
/// each with its reason, instead of being dropped without a word.
#[tokio::test]
async fn granted_rows_without_a_usable_tag_are_left_out_with_a_reason() {
    use crate::agent_configuration::test_support::use_plugin_fixture;
    use crate::plugin_access::LeftOut;
    let (runtime, agent) = runtime_with_head(PlexusPluginCatalog::new(json!({})));
    let _grant = use_plugin_fixture(|request| match request["method"].as_str() {
        Some("plugin_access.list") => Ok(json!({"result": {"plugins": [
            {"package": "@cortexkit/plugin-linear", "state": "granted"},
            {"package": "@cortexkit/plugin-notion", "state": "granted", "tag": "plugin:cortexkit.drive/v1"},
            {"package": "@cortexkit/plugin-drive", "state": "granted", "tag": "plugin:cortexkit.drive/v1"},
            {"package": "@cortexkit/plugin-mail", "state": "none", "tag": "plugin:cortexkit.mail/v1"},
        ]}})),
        Some("plugin_access.get") => {
            assert_eq!(request["params"]["package"], "@cortexkit/plugin-drive");
            Ok(json!({"result": {"state": "none"}}))
        }
        _ => panic!("unexpected plugin access request: {request}"),
    });

    let (tags, left_out) = runtime
        .plugin_access()
        .granted_tags_explained(&agent)
        .await
        .unwrap();

    assert!(tags.is_empty());
    assert_eq!(
        left_out,
        [
            LeftOut {
                package: "@cortexkit/plugin-linear".into(),
                tag: None,
                reason: "the list row has no capability tag",
            },
            LeftOut {
                package: "@cortexkit/plugin-notion".into(),
                tag: Some("plugin:cortexkit.drive/v1".into()),
                reason: "the list row's capability tag names another package",
            },
            LeftOut {
                package: "@cortexkit/plugin-drive".into(),
                tag: Some("plugin:cortexkit.drive/v1".into()),
                reason: "plugin_access.get does not answer granted",
            },
        ]
    );
}

use super::*;

use crate::{agent_configuration::test_support::apple_mail_recording, fetch_plan::mail};
use prefrontal_core_store::mail_notice::MailAssignment;

#[tokio::test]
async fn assigned_mail_has_no_configuration_row_title_or_missing_entry() {
    let provider = "cerebellum";
    let info = capability::info(mail::CAPABILITY).expect("the shared tool contract knows Mail");
    let lists = capabilities(&[mail::CAPABILITY, "browser.use/v1"]);
    // Both configuration pages read a catalog that includes Mail. Neither
    // should depend on the provider hiding the capability from unassigned Fonsos.
    let recording = apple_mail_recording("discovery");
    let catalog = &recording["response"];
    let manifest = manifest_from_answer(provider, catalog).unwrap();
    let mail_tool = manifest
        .tools
        .iter()
        .find(|tool| tool.capabilities.iter().any(|tag| tag == mail::CAPABILITY))
        .unwrap();
    let modules = [
        json!({"module_id":provider,"ready":true,"capabilities":{"provides":["tool-provider/v1"]}}),
    ];
    for has_mail in [true, false] {
        let runtime = runtime();
        let id = seed_head(&runtime);
        if has_mail {
            runtime
                .store
                .refresh_mail_assignments(
                    &[MailAssignment {
                        assignment_id: "assigned".into(),
                        agent_id: id.clone(),
                        module_id: provider.into(),
                        address: "billing@example.com".into(),
                        revision: "1".into(),
                        source: "apple_mail".into(),
                    }],
                    100,
                )
                .unwrap();
        }
        let agent = runtime.store.get_agent_row(&id).unwrap().unwrap();
        let assigned = runtime.store.mail_tool_modules(&id).unwrap();
        assert_eq!(assigned.contains(provider), has_mail);
        let mut selection = crate::fetch_plan::head_selection::HeadSelection::default();
        if has_mail {
            selection
                .mail
                .insert(provider.into(), mail_tool.name.clone());
        }
        let binding = RunnerHeadBinding {
            agent_id: id,
            runner_module: "broca".into(),
            harness: "opencode".into(),
            native_session: "ses_configured".into(),
            project_root: runtime.data_dir().unwrap().display().to_string(),
            model: json!({}),
            plan: json!({"tool_items":[], "composition":{"providers":[]},
                "system_text_items":[{"provider":prefrontal_core::MODULE_ID,"params":{"head_selection":selection}}]}),
            plan_identity: "applied-plan".into(),
            host_started_at_ms: Some(1),
            adopted_at_ms: Some(1),
        };
        let port = HeadCatalog {
            available: true,
            recorded: BTreeMap::from([(provider.into(), (catalog.clone(), catalog.clone()))]),
            ..Default::default()
        };
        let preflighter = Preflighter::new(Arc::new(ManifestCache::new()), Arc::new(port), "test");
        let mut inventory = runtime
            .configuration_inventory_from_catalog(
                Some(&agent),
                Some(&binding),
                None,
                &lists,
                &InstalledPackages::default(),
                ToolInventory::AppliedDefaults,
                InventoryProviders::<_, HeadCatalog> {
                    modules: Some(&modules),
                    shared: &preflighter,
                    scoped_head: None,
                },
            )
            .await
            .unwrap();
        project_applied_head_tools(
            &mut inventory,
            &binding.plan,
            &mut [],
            ToolInventory::AppliedDefaults,
        );
        assert!(!inventory.capabilities.contains_key(mail::CAPABILITY));
        let page = inventory.read(&lists, &[]);
        assert!(page["capabilities"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row["tag"] == "browser.use/v1"));
        let serialized = page.to_string();
        for hidden in [mail::CAPABILITY, mail_tool.name.as_str(), info.title] {
            assert!(
                !serialized.contains(hidden),
                "assignment={has_mail}: {serialized}"
            );
        }
    }
}

use prefrontal_base::persona_flows_ops::{OP_LIST, OP_OVERRIDE};

use super::super::ReadRequest;
use super::*;
use crate::persona_selection_test_support::{
    automations_persona_pins, catalog_fixture, give_automations_persona, seed_flow_answers,
    uninstall_missing_flow, AUTOMATIONS_PERSONA, ENSURED_FLOW, MANDATORY_FLOW, MISSING_FLOW,
    PENDING_FLOW, PRIVATE_FLOW, REFUSED_FLOW, TEMPLATE_FLOW, UNCHOSEN_FLOW,
};

struct Fonso {
    runtime: std::sync::Arc<ManagerRuntime>,
    agent: String,
}

#[tokio::test]
async fn the_page_keeps_what_the_chat_runs_with_when_the_persona_package_is_gone() {
    use prefrontal_core_store::catalog_plan::Signature;

    let runtime = crate::manager_runtime::tests::runtime();
    let agent = super::super::tests::seed_head(&runtime);
    let root = runtime.data_dir().unwrap().to_path_buf();
    let pins = automations_persona_pins(&root);
    let catalog = catalog_fixture(&runtime, &root);
    catalog.publish(3, &pins).await;
    give_automations_persona(&runtime.store, &catalog.consumer, &agent, false);
    let material_key = catalog
        .consumer
        .installed_packages()
        .persona(AUTOMATIONS_PERSONA)
        .unwrap()
        .material_key()
        .to_owned();
    let signature = serde_json::to_string(&Signature {
        persona: AUTOMATIONS_PERSONA.into(),
        material_key: Some(material_key),
        pins: Default::default(),
        plugin_pins: Default::default(),
    })
    .unwrap();
    runtime
        .store
        .with_board_write_for_test(|db| {
            db.execute(
                "INSERT INTO catalog_plan_applied VALUES (?1,?2)",
                [&agent, &signature],
            )
        })
        .unwrap();
    let fonso = Fonso { runtime, agent };
    let shown = |rows: Vec<Value>| -> Vec<_> {
        rows.iter()
            .map(|row| {
                [
                    row["package"].clone(),
                    row["need"].clone(),
                    row["checked"].clone(),
                ]
            })
            .collect()
    };
    let before = shown(fonso.page().await);
    assert!(!before.is_empty());

    let left: Vec<_> = pins
        .iter()
        .filter(|pin| pin["name"] != AUTOMATIONS_PERSONA)
        .cloned()
        .collect();
    catalog.publish(4, &left).await;
    assert_eq!(shown(fonso.page().await), before);
}

impl Fonso {
    async fn new(private: bool) -> Self {
        let runtime = crate::manager_runtime::tests::runtime();
        let agent = super::super::tests::seed_head(&runtime);
        let root = runtime.data_dir().unwrap().to_path_buf();
        let pins = automations_persona_pins(&root);
        let catalog = catalog_fixture(&runtime, &root);
        catalog.publish(3, &pins).await;
        give_automations_persona(&runtime.store, &catalog.consumer, &agent, private);
        uninstall_missing_flow(&catalog, &pins).await;
        seed_flow_answers(&runtime.store, &agent);
        Self { runtime, agent }
    }

    async fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody> {
        self.runtime
            .dispatch_persona_flows(method, params, None, true, true)
            .await
    }

    async fn list(&self) -> Vec<Value> {
        let reply = self
            .call(OP_LIST, json!({"agent": self.agent}))
            .await
            .unwrap();
        assert!(reply["persona"]["sha256"].is_string(), "{reply}");
        reply["flows"].as_array().unwrap().clone()
    }

    async fn page(&self) -> Vec<Value> {
        let page = self
            .runtime
            .read_agent_configuration(ReadRequest {
                agent_id: self.agent.clone(),
            })
            .await
            .unwrap();
        page["flows"].as_array().unwrap().clone()
    }

    async fn switch(&self, package: &str, change: (&str, Value)) -> Result<Value, ErrorBody> {
        self.call(
            OP_OVERRIDE,
            json!({"agent": self.agent, "package": package, change.0: change.1}),
        )
        .await
    }

    /// Every member both replies carry must say the same.
    async fn assert_agrees_with_the_page(&self) {
        let (list, page) = (self.list().await, self.page().await);
        assert_eq!(list.len(), page.len(), "{list:?}\n{page:?}");
        for row in &list {
            let on_page = page
                .iter()
                .find(|other| other["package"] == row["package"])
                .unwrap_or_else(|| panic!("the page doesn't list {row}"));
            for member in ["can_turn_on", "can_turn_off", "template_id"] {
                assert_eq!(row[member], on_page[member], "{member}: {row}\n{on_page}");
            }
            if row["kind"] == "template" {
                assert!(row.get("flow_ids").is_none(), "{row}");
            } else {
                assert_eq!(row["flow_ids"], on_page["flow_ids"], "{row}\n{on_page}");
            }
            assert_eq!(
                row["need"] == "mandatory",
                on_page["need"] == "mandatory",
                "{row}\n{on_page}"
            );
            // The page unticks a flow whose package is missing. The list says
            // so as an error instead, because the person didn't turn it off.
            let missing = row["reason"] == "not_installed";
            assert_eq!(
                on_page["checked"],
                json!(row["off"] == false && !missing),
                "{row}\n{on_page}"
            );
            let ensure = &on_page["ensure"];
            let expected = match (row["state"].as_str().unwrap(), row["reason"].as_str()) {
                ("on", _) if row["kind"] == "template" => Value::Null,
                ("on", _) => json!("ensured"),
                ("pending", Some("pending")) => json!("pending"),
                ("error", Some("not_installed")) => json!("not_installed"),
                ("error", Some(code)) => {
                    assert_eq!(ensure["error"], code, "{row}\n{on_page}");
                    json!("error")
                }
                ("off", None) | ("pending", Some("awaiting_confirmation")) => Value::Null,
                other => panic!("unexpected state {other:?}: {row}"),
            };
            assert_eq!(ensure["state"], expected, "{row}\n{on_page}");
        }
    }
}

fn row<'a>(list: &'a [Value], package: &str) -> &'a Value {
    list.iter()
        .find(|row| row["package"] == package)
        .unwrap_or_else(|| panic!("{package} isn't listed: {list:?}"))
}

#[tokio::test]
async fn the_list_names_a_catalog_personas_flows_as_the_configuration_page_shows_them() {
    for private in [false, true] {
        let fonso = Fonso::new(private).await;
        let list = fonso.list().await;
        assert_eq!(list.len(), if private { 8 } else { 7 }, "{list:?}");
        assert!(list.is_sorted_by_key(|row| row["package"].as_str().unwrap().to_owned()));
        for (package, state, reason, need, on, off) in [
            (ENSURED_FLOW, "on", None, "optional", false, true),
            (MANDATORY_FLOW, "on", None, "mandatory", false, false),
            (
                PENDING_FLOW,
                "pending",
                Some("pending"),
                "optional",
                false,
                true,
            ),
            (UNCHOSEN_FLOW, "off", None, "optional", true, false),
            (
                MISSING_FLOW,
                "error",
                Some("not_installed"),
                "optional",
                true,
                false,
            ),
            (
                REFUSED_FLOW,
                "error",
                Some("param_required"),
                "optional",
                false,
                true,
            ),
            (TEMPLATE_FLOW, "on", None, "optional", false, true),
        ] {
            let row = row(&list, package);
            assert_eq!(row["state"], state, "{row}");
            assert_eq!(row["reason"], json!(reason), "{row}");
            assert_eq!(row["need"], need, "{row}");
            assert_eq!(row["can_turn_on"], on, "{row}");
            assert_eq!(row["can_turn_off"], off, "{row}");
            assert_eq!(row["off"], state == "off", "{row}");
            assert_eq!(row["declared_version"], 0, "{row}");
            let version = (package != MISSING_FLOW).then_some("1.2.0");
            assert_eq!(row["package_version"], json!(version), "{row}");
            assert_eq!(row["pinned_version"], Value::Null, "{row}");
        }
        assert_eq!(row(&list, TEMPLATE_FLOW)["kind"], "template");
        assert_eq!(
            row(&list, ENSURED_FLOW)["flow_ids"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
        if private {
            let row = row(&list, PRIVATE_FLOW);
            assert_eq!(row["state"], "pending", "{row}");
            assert_eq!(row["reason"], "awaiting_confirmation", "{row}");
        }
        fonso.assert_agrees_with_the_page().await;
    }
}

#[tokio::test]
async fn an_override_of_a_catalog_flow_is_saved_as_the_persons_configuration() {
    for private in [false, true] {
        let fonso = Fonso::new(private).await;
        let template_id = row(&fonso.list().await, ENSURED_FLOW)["template_id"].clone();
        // The installed Desktop sends a list row's package. Its template id
        // names the same flow.
        for name in [ENSURED_FLOW, template_id.as_str().unwrap()] {
            let off = fonso.switch(name, ("disabled", json!(true))).await.unwrap();
            assert_eq!(off["agent"], fonso.agent, "{off}");
            assert_eq!(off["package"], name, "{off}");
            assert_eq!(off["flows"][0]["action"], "remove", "{off}");
            let list = fonso.list().await;
            assert_eq!(row(&list, ENSURED_FLOW)["state"], "off", "{list:?}");
            assert_eq!(row(&list, ENSURED_FLOW)["can_turn_on"], true, "{list:?}");
            fonso.assert_agrees_with_the_page().await;

            let on = fonso.switch(name, ("clear", json!(true))).await.unwrap();
            assert_eq!(on["flows"][0]["action"], "ensure", "{on}");
            assert_eq!(row(&fonso.list().await, ENSURED_FLOW)["off"], false);
            fonso.assert_agrees_with_the_page().await;
        }
        let saved = fonso
            .runtime
            .store
            .agent_configuration(&fonso.agent)
            .unwrap()
            .unwrap();
        assert_eq!(saved.revision, 4);
        assert!(saved
            .items
            .iter()
            .any(|item| item.item_id == ENSURED_FLOW && item.checked));
        assert!(fonso
            .runtime
            .store
            .flow_instances(Some(&fonso.agent))
            .unwrap()
            .is_empty());
    }
}

#[tokio::test]
async fn an_override_of_a_catalog_flow_is_refused_like_the_configuration_change() {
    let fonso = Fonso::new(false).await;
    let code = |result: Result<Value, ErrorBody>| result.unwrap_err().code;
    let off = || ("disabled", json!(true));
    assert_eq!(
        code(fonso.switch(MANDATORY_FLOW, off()).await),
        "flow_mandatory"
    );
    assert_eq!(
        code(fonso.switch(ENSURED_FLOW, ("pin_version", json!(1))).await),
        "pin_not_supported"
    );
    assert_eq!(
        code(fonso.switch("@example/flow-unknown", off()).await),
        "invalid_params"
    );
    let params = json!({"agent": fonso.agent, "package": ENSURED_FLOW, "disabled": true});
    let refused = fonso
        .runtime
        .dispatch_persona_flows(OP_OVERRIDE, params, None, true, false)
        .await;
    assert_eq!(code(refused), "operator_carrier_required");
    assert!(fonso
        .runtime
        .store
        .agent_configuration(&fonso.agent)
        .unwrap()
        .is_none());
}

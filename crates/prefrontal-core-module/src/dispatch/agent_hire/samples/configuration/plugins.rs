use super::*;
use prefrontal_core_module::agent_configuration::test_support::use_plugin_fixture;
use sha2::{Digest, Sha256};

mod plexus_hints;

const LIST: &[u8] = include_bytes!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../test-vectors/plugin-access-v1/list.json"
));
const SUMS: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../test-vectors/plugin-access-v1/SHA256SUMS"
));

/// A list whose capability tags name their packages, which a guide needs to be
/// matched to its plugin.
const TAGGED_LIST: &[u8] = include_bytes!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../test-vectors/plexus-plugin-knowhow-1219/plugin-access-list.json"
));

/// Service Connections' answer to the calls that name no plugin list.
fn other_answer(request: &Value, skills: Value) -> Value {
    match request["method"].as_str().unwrap() {
        "plugin_access.get" => json!({"result":{"state":"granted"}}),
        "plugin_skills.list" => {
            json!({"result":{"revision":"all", "skills":skills, "unavailable_sources":[]}})
        }
        method => panic!("unexpected plugin request: {method}"),
    }
}

pub(super) async fn capture(
    fixture: &Fixture,
    module: &mut ModuleHarness,
    desktop: RouteHandle,
    samples: &mut Samples,
    agent: &str,
) {
    for (name, bytes) in [("list.json", LIST)] {
        assert!(SUMS
            .lines()
            .any(|line| line == format!("{:x}  {name}", Sha256::digest(bytes))));
    }
    let list: Value = serde_json::from_slice(LIST).unwrap();
    let read = json!({"agentId": agent});
    let request = |key: &str, changes: Value| {
        json!({
            "agentId":agent, "expectedRevision":0, "requestKey":key, "changes":changes,
        })
    };
    let package = "@cortexkit/plugin-notion";
    let agent_id = agent.to_owned();
    let list_request = json!({"method":"plugin_access.list","params":{"agent_id":agent}});
    let recorded = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
    let observed = recorded.clone();
    let plugin_fixture = use_plugin_fixture(move |request| {
        assert_eq!(request["params"]["agent_id"], agent_id);
        if request["method"] != "plugin_access.list" {
            return Ok(other_answer(request, json!([])));
        }
        let mut observed = observed.borrow_mut();
        observed.push(request.clone());
        match observed.len() {
            1 => Ok(list["granted"].clone()),
            2 => Ok(list["refusal"].clone()),
            _ => panic!("unexpected plugin access request: {request}"),
        }
    });
    let before =
        flow_switches::capture(fixture, module, desktop, samples, "plugins", read.clone()).await;
    assert_eq!(
        before["result"]["plugins"],
        json!([
            {"package":"@cortexkit/plugin-drive", "state":"off", "delivery":"search"},
            {"package":package, "state":"on", "delivery":"search"},
        ])
    );
    let disable = json!({"kind":"plugin","itemId":package,"checked":false});
    let refused = app_reads::capture(
        module,
        desktop,
        samples,
        "plugin_change_refused",
        CONFIGURE,
        request("plugin-off", json!([disable])),
    )
    .await;
    assert_eq!(refused["code"], "invalid_params");
    let mixed = app_reads::capture(
        module,
        desktop,
        samples,
        "plugin_mixed_refused",
        CONFIGURE,
        request(
            "plugin-mixed",
            json!([disable, {"kind":"skill","id":"git","checked":true}]),
        ),
    )
    .await;
    assert_eq!(mixed["code"], "invalid_params");
    let down = flow_switches::capture(
        fixture,
        module,
        desktop,
        samples,
        "plugins_unavailable",
        read,
    )
    .await;
    assert_eq!(down["result"]["plugins"], json!([]));
    assert_eq!(down["result"]["pluginsUnavailable"], true);
    assert_eq!(*recorded.borrow(), [list_request.clone(), list_request]);
    drop(plugin_fixture);
}

pub(super) async fn capture_delivery(samples: &mut Samples) {
    let fixture = Fixture::new();
    let operator = hire_cases::route("ck-desktop", true, false);
    let hire = hire_cases::capture(
        &fixture,
        &mut Samples::new(),
        "plugin-delivery-identity",
        &operator,
        hire_params("plugin-delivery-identity", json!({"project_id": PROJECT})),
        RunnerReply::Accept,
    )
    .await;
    let mut module = ModuleHarness::start(|_| fixture.handler.clone(), std::iter::empty()).await;
    let desktop = module
        .bind_route(crate::operator_app_authority::desktop_bind_request(
            12,
            "ck-desktop",
            "config-plugin-delivery",
        ))
        .await;
    let agent = hire["agent_id"].as_str().unwrap();
    let package = "@cortexkit/plugin-notion";
    let list: Value = serde_json::from_slice(TAGGED_LIST).unwrap();
    let agent_id = agent.to_owned();
    let _fixture = use_plugin_fixture(move |request| {
        assert_eq!(request["params"]["agent_id"], agent_id);
        if request["method"] == "plugin_access.list" {
            return Ok(list.clone());
        }
        let guide = json!([{"id":"notion-guide", "name":"notion", "title":"Notion",
            "description":"How to use Notion.", "guide":true, "source":{
                "kind":"plugin_package", "package":"@cortexkit/plugin-notion", "plugin_title":"Notion"}}]);
        Ok(other_answer(request, guide))
    });
    let mut revision = fixture
        .store()
        .agent_configuration(agent)
        .unwrap()
        .unwrap()
        .revision;
    for (delivery, name, page) in [
        ("pinned", "plugin_pin", "plugin_pinned"),
        ("search", "plugin_search", "plugin_searchable"),
    ] {
        let changed = app_reads::capture(
            &mut module,
            desktop,
            samples,
            name,
            CONFIGURE,
            patch(
                agent,
                revision,
                name,
                json!([{"kind":"plugin","id":package,"delivery":delivery}]),
            ),
        )
        .await;
        revision += 1;
        assert_eq!(changed["result"]["revision"], revision, "{changed}");
        let read = app_reads::capture(
            &mut module,
            desktop,
            samples,
            page,
            READ,
            json!({"agentId":agent}),
        )
        .await;
        assert_eq!(
            read["result"]["plugins"][1],
            json!({"package":package,"state":"on","delivery":delivery})
        );
    }
    module.shutdown().await;
}

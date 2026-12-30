use super::*;

use crate::{
    head_tools::{CallFailure, Port, RouteLease},
    BoxFuture,
};
use prefrontal_core_store::relay_record::RelayContext;
use std::sync::atomic::AtomicBool;

struct Recorded {
    describe: Value,
    request: Value,
    response: Value,
    discovery: Option<(Value, Value)>,
}

impl Port for Recorded {
    fn modules(&self) -> BoxFuture<'_, Result<Vec<Value>, String>> {
        panic!("the program already has its provider list")
    }

    fn ensure_head_route<'a>(
        &'a self,
        _: &'a str,
        _: &'a RelayContext,
    ) -> BoxFuture<'a, Result<RouteLease, ErrorBody>> {
        panic!("reading a catalog does not open a tool route")
    }

    fn catalog<'a>(
        &'a self,
        _: &'a str,
        _: &'a Path,
        _: Value,
    ) -> BoxFuture<'a, Result<Value, String>> {
        panic!("Mail's catalog is scoped to the Fonso")
    }

    fn scoped_run_catalog<'a>(
        &'a self,
        _: &'a str,
        _: &'a Path,
        request: Value,
        scope: &'a HeadScope,
    ) -> BoxFuture<'a, Result<Value, ErrorBody>> {
        Box::pin(async move {
            assert_eq!(scope.agent_id, "assigned-fonso");
            let (expected, response) = self
                .discovery
                .as_ref()
                .filter(|(expected, _)| expected["params"] == request["params"])
                .map_or((&self.request, &self.response), |(expected, response)| {
                    (expected, response)
                });
            assert_eq!(request.get("preset"), expected.get("preset"));
            assert_eq!(
                serde_json::to_vec(&request["params"]).unwrap(),
                serde_json::to_vec(&expected["params"]).unwrap()
            );
            Ok(response.clone())
        })
    }

    fn scoped_describe<'a>(
        &'a self,
        _: &'a str,
        _: &'a Path,
        scope: &'a HeadScope,
    ) -> BoxFuture<'a, Result<Value, String>> {
        Box::pin(async move {
            assert_eq!(scope.agent_id, "assigned-fonso");
            Ok(self.describe.clone())
        })
    }

    fn call<'a>(
        &'a self,
        _: &'a str,
        _: &'a RelayContext,
        _: Vec<u8>,
        _: &'a AtomicBool,
    ) -> BoxFuture<'a, Result<Value, CallFailure>> {
        panic!("reading a catalog does not call a tool")
    }
}

fn apple(case: &str) -> Value {
    let pairs: Vec<Value> = serde_json::from_str(include_str!(
        "../../../../test-vectors/cerebellum-mail-catalog-v1/catalog.json"
    ))
    .unwrap();
    pairs.into_iter().find(|pair| pair["case"] == case).unwrap()
}

fn gmail(case: &str) -> Value {
    let pairs: Value = serde_json::from_str(include_str!(
        "../../../../test-vectors/plexus-mail-catalog-v1/catalog.json"
    ))
    .unwrap();
    pairs[case].clone()
}

#[tokio::test]
async fn mail_program_catalog_replays_scoped_provider_selectors() {
    let scope = HeadScope {
        agent_id: "assigned-fonso".into(),
        session_id: "session".into(),
        harness: "runner".into(),
        scope_ref: "scope".into(),
        scope_epoch: 1,
        attributes: Default::default(),
    };
    for (provider, catalog, describe, response_key, other_tools) in [
        (
            "cerebellum",
            apple("mail-only"),
            apple("role")["response"].clone(),
            "response",
            false,
        ),
        (
            "cerebellum",
            apple("all-omit"),
            apple("role")["response"].clone(),
            "response",
            true,
        ),
        (
            "cerebellum",
            apple("no-assignment"),
            apple("role")["response"].clone(),
            "response",
            true,
        ),
        (
            "plexus",
            gmail("program-only-mail"),
            gmail("role-describe")["reply"]["body"].clone(),
            "reply",
            false,
        ),
        (
            "plexus",
            gmail("head-program-tools"),
            gmail("role-describe")["reply"]["body"].clone(),
            "reply",
            true,
        ),
    ] {
        let response = if response_key == "reply" {
            catalog[response_key]["body"].clone()
        } else {
            catalog[response_key].clone()
        };
        let mut request = catalog["request"]["arguments"].clone();
        if provider == "plexus" {
            // The recording predates the request to ask Plexus to omit an address
            // that was unassigned after our last plan instead of refusing its catalog.
            request["params"]["tools_missing"] = json!("omit");
        }
        let discovery = (provider == "plexus" && other_tools).then(|| {
            let pair = gmail("head-empty-params");
            (
                pair["request"]["arguments"].clone(),
                pair["reply"]["body"].clone(),
            )
        });
        let tool = if provider == "plexus" {
            "mail_gmail"
        } else {
            "mail_apple"
        };
        let mut selection = HeadSelection::default();
        selection.mail.insert(provider.into(), tool.into());
        let prior: Vec<_> = response["tools"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|definition| definition["name"] != tool)
            .cloned()
            .collect();
        let plan = json!({"tool_items":[],"composition":{"providers":[{"provider":provider,"tools":prior}]}});
        let existing = (provider == "cerebellum" && other_tools).then(|| CatalogPreset {
            preset: None,
            params: serde_json::from_value(json!({
                "direct":["ability_use","browser_use","computer_use"],
                "tools":["ability_use","browser_use","computer_use"],
            }))
            .unwrap(),
        });
        let run = Run {
            root: Path::new(prefrontal_test_support::test_absolute_path!("/project")),
            scope: &scope,
            selection: Some(&selection),
            worker_plan: None,
            head_plan: Some(&plan),
            runner_plan: Some(&plan),
            compaction_provider: None,
            observed: true,
        };
        let tools = HeadTools::with_port(
            crate::relay_custody::test_store(),
            Arc::new(Recorded {
                request,
                describe,
                response: response.clone(),
                discovery,
            }),
        );
        let module = json!({"module_id":provider,"ready":true,"state":"running"});
        let answer = tools
            .ask_direct(&run, &module, provider, &plan, existing)
            .await;
        let (Some(catalog_tools), _) =
            tools.admit_direct(&run, provider, &plan, &answer, &mut |_, _, _, _| {})
        else {
            panic!("the recorded {provider} catalog was not admitted");
        };
        assert_eq!(
            catalog_tools,
            response["tools"].as_array().unwrap().as_slice()
        );
    }
}

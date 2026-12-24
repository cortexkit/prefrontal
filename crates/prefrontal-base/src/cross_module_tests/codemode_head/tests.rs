use crate::codemode_head::*;
use serde_json::{json, Value};

#[test]
fn program_catalog_is_capability_selected_and_keeps_head_schemas() {
    let served = crate::forwarding_provider::ServedTools::from_catalog_modules(&[]);
    let answer = crate::forwarding_provider::answer_catalog(&json!({}), &served).unwrap();
    let call_modes_provider = json!({"capabilities":{"provides":["call-modes/v1"]}});
    // Default discovery: a direct (classic) tool list built from core's
    // catalog includes inbox tools alongside sidekick and review. Their
    // availability does not depend on enabling program tools.
    let direct: Vec<&Value> = answer["tools"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|tool| {
            crate::fetch_plan::preflight::catalog_tool_serves_classic(&call_modes_provider, tool)
        })
        .collect();
    assert_eq!(
        direct.iter().map(|t| t["name"].clone()).collect::<Vec<_>>(),
        [
            json!("sidekick"),
            json!("review"),
            json!("inbox"),
            json!("notify"),
            json!("say"),
            json!("ask"),
        ]
    );
    assert_eq!(
        direct[0]["capabilities"],
        json!([crate::worker_tools::SIDEKICK_CAPABILITY])
    );
    assert_eq!(
        direct[1]["capabilities"],
        json!([crate::reviews::REVIEW_CAPABILITY])
    );
    // The classic tools, `say`, then the program tools.
    assert_eq!(answer["tools"].as_array().unwrap().len(), 6 + TOOLS.len());
    let mut run_answer = answer.clone();
    declare_modes(&mut run_answer["tools"]);
    declare_run_modes(&mut run_answer["tools"]);
    let module = json!({"module_id":"replacement-core", "capabilities":{"provides":["call-modes/v1", CAPABILITY]},
        "roles":[{"role":"tool_provider","tools":run_answer["tools"]}]});
    let tools = crate::codemode_scope::catalog_for_parent(&[module.clone()], true).unwrap();
    let mut names: Vec<_> = TOOLS
        .iter()
        .copied()
        .chain(SHARED_TOOLS.iter().copied())
        .collect();
    names.sort();
    assert_eq!(
        tools.iter().map(|t| t.tool.as_str()).collect::<Vec<_>>(),
        names
    );
    assert!(tools.iter().all(|t| t.module == "replacement-core"));
    assert!(
        crate::codemode_scope::catalog_for_parent(&[module.clone()], false)
            .unwrap()
            .is_empty()
    );
    // Core's own catalog, not only the run catalog, carries the modes:
    // Basal reads them from it.
    for tool in answer["tools"].as_array().unwrap() {
        let name = tool["name"].as_str().unwrap();
        let modes = if name == "say" {
            json!(["classic"])
        } else if TOOLS.contains(&name) {
            json!(["codemode"])
        } else {
            json!(["classic", "codemode"])
        };
        assert_eq!(tool["modes"], modes, "{name}");
    }
    for tool in run_answer["tools"].as_array().unwrap() {
        let name = tool["name"].as_str().unwrap();
        if TOOLS.contains(&name) {
            assert_eq!(tool["input_schema"], input_schema(name).unwrap());
            assert_eq!(tool["modes"], json!(["codemode"]));
            assert_eq!(tool["capabilities"], json!([TOOL_CAPABILITY]));
            assert!(!crate::fetch_plan::preflight::catalog_tool_serves_classic(
                &json!({"capabilities":{"provides":["call-modes/v1"]}}),
                tool
            ));
        }
    }
    assert!(names.contains(&"ask"));
    assert!(names.contains(&"notify"));
    assert!(!names.contains(&"say"));
    // `workspace` stays off programs: it is served only to a workspace head's runner,
    // on the head's own tool route.
    for name in crate::runner_head_tools::TOOLS {
        assert_eq!(
            names.contains(name),
            !matches!(*name, "say" | "workspace"),
            "{name}"
        );
    }
    // Basal serves `flow` itself, so core's catalog carries no copy. A
    // head program still gets `flow` from Basal's catalog entry, under
    // Basal's module id, like any other provider tool.
    assert!(!names.contains(&"flow"));
    let basal = json!({"module_id":"basal", "capabilities":{"provides":["call-modes/v1"]},
        "roles":[{"role":"tool_provider","tools":[
            {"name":"flow","modes":["classic","codemode"],"capabilities":["basal:flow.manage/v1"]}]}]});
    let with_basal = crate::codemode_scope::catalog_for_parent(&[module, basal], true).unwrap();
    let flow: Vec<_> = with_basal.iter().filter(|t| t.tool == "flow").collect();
    assert_eq!(flow.len(), 1);
    assert_eq!(flow[0].module, "basal");
    let ask = direct.iter().find(|tool| tool["name"] == "ask").unwrap();
    let direct_ask = crate::runner_head_tools::catalog_tool("ask").unwrap();
    assert_eq!(ask["description"], json!(direct_ask.description));
    assert_eq!(ask["input_schema"], direct_ask.input_schema);
    assert_eq!(ask["result_format"], "tool-result/v1");
    assert_eq!(ask["version"], "1.6.0");
    let workers =
        crate::forwarding_provider::answer_catalog(&json!({"preset":"worker"}), &served).unwrap();
    let skill = workers["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["name"] == "knowhow")
        .unwrap();
    assert!(crate::fetch_plan::preflight::catalog_tool_serves_classic(
        &json!({"capabilities":{"provides":["call-modes/v1"]}}),
        skill
    ));
    for tool in workers["tools"].as_array().unwrap() {
        let name = tool["name"].as_str().unwrap();
        assert!(!TOOLS.contains(&name) || name == "knowhow", "{name}");
        assert!(
            !tool["capabilities"]
                .as_array()
                .unwrap()
                .iter()
                .filter_map(Value::as_str)
                .any(is_program_tool_tag),
            "{name}"
        );
    }
}

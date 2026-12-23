//! Composition of a head whose persona option selects its message tool. It reads the
//! test-only `say` stand-in on `ServedTools`, which exists only in this crate's
//! own test build, so it lives outside the tests the integration binary shares.

use super::tests::{enabled_tools, modules};
use super::*;
use crate::fetch_plan::plan::{build_plan, PlanSpec};
use crate::forwarding_provider::ServedTools;

#[test]
fn head_persona_message_tool_composes_say_or_the_byte_identical_notify_plan() {
    use crate::persona::manifest::{effective_message_tool, effective_options, revision_options};
    use cortexkit_role_tool_provider::catalog::{schema_digest, CatalogTool};

    let options = revision_options(&json!({"options":[{
        "id":"reply_style", "title":"Replies", "default":"while_working", "values":[
            {"id":"while_working", "title":"While working", "message_tool":"say"},
            {"id":"end_of_turn", "title":"At the end", "message_tool":"notify"}
        ]
    }]}))
    .unwrap();
    let saved = [("reply_style".into(), "end_of_turn".into())].into();
    let end_of_turn = effective_message_tool(&options, &effective_options(&options, Some(&saved)));
    assert_eq!(end_of_turn.as_str(), "notify");
    let default = effective_message_tool(&options, &effective_options(&options, None));
    assert_eq!(default.as_str(), "say");

    let modules = modules();
    let served = enabled_tools(&modules);
    let compose = |served: &ServedTools, message_tool| {
        let mut spec = PlanSpec::default();
        use_runner_head_tools_cached(&mut spec, &modules, served, true, message_tool, None)
            .unwrap();
        build_plan(&spec).unwrap()
    };
    let before = compose(&served, None);
    let mut served = served;
    let schema = json!({"type":"object"});
    served.test_runner_head_tool = Some(CatalogTool::new(
        "say",
        schema_digest(&schema).unwrap(),
        crate::forwarding_provider::TOOL_SEMANTICS,
        schema,
    ));
    let ordinary = compose(&served, Some(end_of_turn.as_str()));
    assert_eq!(
        serde_json::to_vec(&ordinary.value).unwrap(),
        serde_json::to_vec(&before.value).unwrap()
    );
    assert_eq!(ordinary.identity, before.identity);
    assert!(ordinary.tool_names.iter().any(|name| name == "notify"));
    assert!(!ordinary.tool_names.iter().any(|name| name == "say"));

    let trial = compose(&served, Some(default.as_str()));
    let expected: std::collections::BTreeSet<_> = ordinary
        .tool_names
        .iter()
        .map(String::as_str)
        .filter(|name| *name != "notify")
        .chain(["say"])
        .collect();
    assert_eq!(
        trial
            .tool_names
            .iter()
            .map(String::as_str)
            .collect::<std::collections::BTreeSet<_>>(),
        expected
    );
    assert_ne!(trial.identity, ordinary.identity);
}

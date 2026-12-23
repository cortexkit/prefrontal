use super::*;
use prefrontal_base::{
    fetch_plan::{plan::build_plan, production::add_ability_head_tool},
    runner_head_tools::{ABILITY_CAPABILITY, ABILITY_USE, CEREBELLUM_HEAD_PROVIDER, PRESET},
};

fn spec() -> PlanSpec {
    let mut spec = PlanSpec::default();
    let core = prefrontal_core::MODULE_ID;
    spec.tool_items.push(ToolItem {
        item: PlanItem::new(core, PRESET, json!({})),
        tools: Vec::new(),
    });
    spec.system_text_items
        .push(PlanItem::new(core, "head", json!({})));
    spec
}

fn module(advertises_tool: bool) -> Value {
    let tools = if advertises_tool {
        json!([{"name":ABILITY_USE}])
    } else {
        json!([])
    };
    json!({"module_id":CEREBELLUM_HEAD_PROVIDER,"ready":true,
        "capabilities":{"provides":["tool-provider/v1","call-modes/v1"]},
        "roles":[{"role":"tool_provider","tools":tools}]
    })
}

#[tokio::test]
async fn ability_use_is_program_only_unless_direct_delivery_is_chosen() {
    use ConfigurationDelivery::{Direct, Search};
    let preflighter = Preflighter::new(
        Arc::new(ManifestCache::new()),
        ProviderPort::default(),
        "test",
    );
    let root = Path::new("/");
    let mut without = spec();
    let before = build_plan(&without).unwrap();
    add_ability_head_tool(&preflighter, &mut without, &[module(false)], root, Search)
        .await
        .unwrap();
    assert_eq!(build_plan(&without).unwrap().value, before.value);

    let mut deferred = spec();
    add_ability_head_tool(&preflighter, &mut deferred, &[module(true)], root, Search)
        .await
        .unwrap();
    let plan = build_plan(&deferred).unwrap();
    assert!(!plan.tool_names.iter().any(|name| name == ABILITY_USE));
    let selection = HeadSelection::from_plan(&plan.value).unwrap().unwrap();
    assert!(selection.contains_tool(CEREBELLUM_HEAD_PROVIDER, ABILITY_USE));
    assert_eq!(selection.capabilities[ABILITY_CAPABILITY].delivery, Search);
    let program = selection
        .runner_provider_request(CEREBELLUM_HEAD_PROVIDER)
        .unwrap();
    assert_eq!(program.params["direct"], json!([ABILITY_USE]));
    assert!(plan.tool_definitions[ABILITY_USE]["modes"]
        .as_array()
        .unwrap()
        .iter()
        .any(|mode| mode == "codemode"));

    let mut direct = spec();
    add_ability_head_tool(&preflighter, &mut direct, &[module(true)], root, Direct)
        .await
        .unwrap();
    let direct = build_plan(&direct).unwrap();
    assert!(direct.tool_names.iter().any(|name| name == ABILITY_USE));
    assert_eq!(
        direct.value["tool_items"][1]["params"]["direct"],
        json!([ABILITY_USE])
    );
}

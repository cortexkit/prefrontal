//! Model Runner's own model tools, which only code programs can call, replayed
//! from its recorded `role.describe` and `tool.catalog` answers.

use super::*;

const MODULE: &str = "broca";
const TAGS: [&str; 3] = ["llm.classify/v1", "llm.complete/v1", "llm.extract/v1"];
const NAMES: [&str; 3] = ["llm_classify", "llm_complete", "llm_extract"];

fn recorded() -> Value {
    serde_json::from_str(include_str!(
        "../../../../../../test-vectors/broca-model-tools-catalog-v1/samples.json"
    ))
    .unwrap()
}

/// Answers only requests that were recorded, with exactly those parameters.
#[derive(Default)]
struct RecordedPort {
    asked: Arc<Mutex<Vec<Value>>>,
}

impl PreflightPort for RecordedPort {
    fn describe<'a>(
        &'a self,
        _: &'a str,
        _: &'a Path,
    ) -> Pin<Box<dyn Future<Output = Result<Value, PreflightError>> + Send + 'a>> {
        Box::pin(async { Ok(recorded()["role-describe"]["answer"].clone()) })
    }

    fn catalog<'a>(
        &'a self,
        _: &'a str,
        _: &'a Path,
        request: Value,
    ) -> Pin<Box<dyn Future<Output = Result<Value, PreflightError>> + Send + 'a>> {
        Box::pin(async move {
            self.asked.lock().unwrap().push(request["params"].clone());
            Ok(recorded()
                .as_object()
                .unwrap()
                .values()
                .find(|case| {
                    case["request"]["name"] == "tool.catalog"
                        && case["request"]["arguments"]["digest_only"].is_null()
                        && case["request"]["arguments"]["params"] == request["params"]
                })
                .unwrap_or_else(|| panic!("no recording for {request}"))["answer"]
                .clone())
        })
    }
}

#[tokio::test]
async fn ticked_model_tools_reach_programs_and_never_the_normal_tools() {
    let modules = [
        json!({"module_id":MODULE,"capabilities":{"provides":["tool-provider/v1","call-modes/v1"]}}),
    ];
    let mut spec = PlanSpec::default();
    spec.system_text_items
        .push(PlanItem::new(prefrontal_core::MODULE_ID, "head", json!({})));
    let port = RecordedPort::default();
    let asked = port.asked.clone();
    let preflighter = Preflighter::new(Arc::new(ManifestCache::new()), port, "test");
    let root = Path::new("/");
    let providers = provider_catalogs(&spec, &preflighter, &modules, root, None).await;
    let provider = &providers[MODULE];
    assert!(provider.tools_param && provider.direct_param && provider.omit_param);

    let mut inventory = Inventory {
        codemode: true,
        ..Default::default()
    };
    add_catalogue(
        &mut inventory,
        MODULE,
        &provider.manifest,
        State::Served,
        provider.direct_param,
    );
    let lists = PersonaLists::default();
    // One tick is from before Direct was withdrawn for these tools.
    let stored = [
        choice(TAGS[0], true, ConfigurationDelivery::Direct, MODULE, &[]),
        choice(TAGS[1], true, ConfigurationDelivery::Pinned, MODULE, &[]),
        choice(TAGS[2], true, ConfigurationDelivery::Search, MODULE, &[]),
    ];
    let page = inventory.read(&lists, &stored);
    let rows = page["other"]["capabilities"].as_array().unwrap();
    for (tag, title) in TAGS.into_iter().zip([
        "Model classification",
        "Model completion",
        "Model extraction",
    ]) {
        let row = rows.iter().find(|row| row["tag"] == tag).unwrap();
        assert_eq!(row["title"], title, "{row}");
        assert_eq!(row["deliveries"], json!(["pinned", "search"]), "{row}");
    }

    let mut selection = inventory.head_selection(&lists, &stored).unwrap();
    apply_selection(
        &mut spec,
        &preflighter,
        root,
        providers,
        &configured_capabilities(&lists, &stored),
        &mut selection,
        false,
    )
    .await
    .unwrap();
    // The runner repeats the plan item's request, so it has to be one that
    // Model Runner answers without offering the model a tool it can't call.
    let programs_only = &recorded()["catalog-programs-only"]["request"]["arguments"]["params"];
    assert_eq!(asked.lock().unwrap().last(), Some(programs_only));
    let item = spec
        .tool_items
        .iter()
        .find(|item| item.item.provider == MODULE)
        .unwrap();
    assert_eq!(&Value::Object(item.item.params.clone()), programs_only);
    assert!(item.tools.is_empty());
    let plan = prefrontal_base::fetch_plan::plan::build_plan(&spec).unwrap();
    assert!(!plan
        .tool_names
        .iter()
        .any(|name| NAMES.contains(&name.as_str())));

    // A program asks for the catalog on its own, without the direct filter.
    let request = selection.providers[MODULE].request();
    let answer = preflighter
        .port_for_tests()
        .catalog(MODULE, root, request)
        .await
        .unwrap();
    let mut module = modules[0].clone();
    module["roles"] = json!([{"role":"tool_provider","tools":answer["tools"]}]);
    let catalog = |selection: &HeadSelection| -> Vec<String> {
        prefrontal_base::codemode_scope::catalog_with_head_plan(
            std::slice::from_ref(&module),
            Some(selection),
            None,
            &prefrontal_core_store::runner_head_typed::PlanRoutes::Unmarked,
        )
        .unwrap()
        .into_iter()
        .map(|tool| tool.tool)
        .collect()
    };
    assert_eq!(catalog(&selection), NAMES);
    selection.capabilities.remove(TAGS[1]);
    assert_eq!(catalog(&selection), [NAMES[0], NAMES[2]]);
}

/// From 0.4.281 on, Model Runner explains its model tools with a guide. The tags are
/// defined ones, so the names a person reads don't come with it.
#[test]
fn a_model_tool_s_recorded_guide_is_read_and_passes_the_contract_s_check() {
    let answer: Value = serde_json::from_str(include_str!(
        "../../../../../../test-vectors/broca-model-tools-catalog-v1/classify-with-guide.json"
    ))
    .unwrap();
    let typed: cortexkit_role_tool_provider::catalog::CatalogAnswer =
        serde_json::from_value(answer.clone()).unwrap();
    cortexkit_role_tool_provider::catalog::check_capability_guides(&typed).unwrap();

    let manifest =
        prefrontal_base::fetch_plan::preflight::manifest_from_answer(MODULE, &answer).unwrap();
    let guide = &manifest.capability_guides[TAGS[0]];
    assert!(guide.title.is_none() && guide.summary.is_none());
    assert!(guide.guide.contains("max_cost_usd"));
}

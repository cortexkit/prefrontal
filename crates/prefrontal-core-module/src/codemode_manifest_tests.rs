use super::*;

/// Basal admits a program's call to core only for a tool core's HELLO
/// manifest declares, and validates its arguments against the manifest's
/// schema. The manifest declares each codemode catalog tool with the
/// executor's schema. Ask also admits the classic worker schema.
#[test]
fn manifest_declares_the_codemode_tools_with_the_executor_schemas() {
    let printed = serde_json::to_value(manifest(
        "manifest-tools-test",
        &ProjectsRegistryConfig::from_startup_env(Path::new("")),
    ))
    .unwrap();
    let declared: Vec<&Value> = printed["provides"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|role| role["role"] == "tool_provider")
        .flat_map(|role| role["tools"].as_array().unwrap())
        .collect();
    use prefrontal_core_module::codemode_head::input_schema;
    let classic: Vec<String> = tool_provider_tools().into_iter().map(|t| t.name).collect();
    // Sidekick runs declare their reader tools so Basal may call them, but
    // only a sidekick's own run catalog serves them, never core's codemode.
    let sidekick_run: Vec<String> =
        prefrontal_core_module::codemode_scope::sidekick_run::manifest_tools()
            .map(|t| t.name)
            .collect();
    let program: std::collections::BTreeMap<&str, &Value> = declared
        .iter()
        .filter(|tool| {
            tool["name"] == "ask"
                || !classic
                    .iter()
                    .chain(&sidekick_run)
                    .any(|name| tool["name"] == name.as_str())
        })
        .map(|tool| {
            let name = tool["name"].as_str().unwrap();
            let schema = &tool["schema"];
            if name == "ask" {
                let branches = schema["anyOf"].as_array().unwrap();
                assert_eq!(branches.len(), 2);
                assert_eq!(branches[0], ask_tool_schema());
                (name, &branches[1])
            } else {
                (name, schema)
            }
        })
        .collect();

    // What core's own catalog serves in codemode, read the way Basal reads it.
    let catalog = prefrontal_core_module::forwarding_provider::answer_catalog(
        &json!({}),
        &prefrontal_core_module::forwarding_provider::ServedTools::from_catalog_modules(&[]),
    )
    .unwrap();
    let codemode: std::collections::BTreeMap<&str, &Value> = catalog["tools"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|tool| {
            tool["modes"]
                .as_array()
                .is_some_and(|modes| modes.iter().any(|mode| mode == "codemode"))
        })
        .map(|tool| (tool["name"].as_str().unwrap(), &tool["input_schema"]))
        .collect();
    assert_eq!(program, codemode);
    for (name, schema) in &program {
        assert_eq!(
            input_schema(name).as_ref(),
            Some(*schema),
            "{name}: the program executor validates a different schema"
        );
    }
    for name in [
        "work", "board", "room", "knowhow", "sidekick", "review", "ask", "notify",
    ] {
        assert!(program.contains_key(name), "{name} is not declared");
    }
    // Each name is declared once: a program tool never shadows a classic one.
    let mut names: Vec<&str> = declared
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect();
    names.sort_unstable();
    let total = names.len();
    names.dedup();
    assert_eq!(names.len(), total);
}

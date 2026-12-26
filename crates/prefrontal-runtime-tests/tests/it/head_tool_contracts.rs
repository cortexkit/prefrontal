use serde::Deserialize;
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};

const HEAD_TOOL_CONTRACTS: &[u8] =
    include_bytes!("../../../prefrontal-core-module/generated/head-tool-contracts.json");

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct HeadToolContract {
    name: String,
    description: String,
    wire_schema: Map<String, Value>,
}

#[test]
fn committed_head_tool_contracts_decode_every_entry() {
    let contracts: Vec<HeadToolContract> =
        serde_json::from_slice(HEAD_TOOL_CONTRACTS).expect("head tool contracts must decode");
    assert!(
        !contracts.is_empty(),
        "head tool contracts must not be empty"
    );
    for contract in contracts {
        assert!(!contract.name.is_empty(), "every contract needs a name");
        assert!(
            !contract.description.is_empty(),
            "{} needs a description",
            contract.name
        );
        assert!(
            !contract.wire_schema.is_empty(),
            "{} needs a wireSchema",
            contract.name
        );
    }
}

#[test]
fn work_spec_schema_keeps_draft_refires_without_predraft() {
    let contracts: Vec<HeadToolContract> = serde_json::from_slice(HEAD_TOOL_CONTRACTS).unwrap();
    let work = contracts
        .iter()
        .find(|contract| contract.name == "work")
        .unwrap();
    let properties = work.wire_schema["properties"].as_object().unwrap();
    assert!(properties.contains_key("draft"));
    assert!(properties.contains_key("prompt"));
    assert!(properties.contains_key("prompt_file"));
    assert!(!properties.contains_key("predraft"));
}

#[test]
fn committed_head_tool_contracts_bytes_are_pinned() {
    // Runner heads consume this committed source directly; changing its bytes
    // requires an intentional review of the tool descriptions and schemas.
    assert_eq!(
        format!("{:x}", Sha256::digest(HEAD_TOOL_CONTRACTS)),
        "9e228c38b579453b70c73d0b959fe814e6e3da281c51cee331943ab5e08cc9e4"
    );
}

#[test]
fn ask_keeps_byte_offsets_separate_from_list_continuations() {
    for schema in [
        prefrontal_core_module::codemode_head::input_schema("ask").unwrap(),
        prefrontal_core_module::runner_head_tools::input_schema("ask").unwrap(),
    ] {
        assert_eq!(schema["properties"]["offset"]["type"], "integer");
        assert_eq!(schema["properties"]["after"]["type"], "string");
        assert_eq!(schema["properties"]["after"]["minLength"], 1);
        assert!(!schema["required"]
            .as_array()
            .is_some_and(|fields| fields.contains(&json!("after"))));
    }
}

#[test]
fn ask_attachment_is_an_optional_string_in_both_tool_schemas() {
    for schema in [
        prefrontal_core_module::codemode_head::input_schema("ask").unwrap(),
        prefrontal_core_module::runner_head_tools::input_schema("ask").unwrap(),
    ] {
        assert_eq!(
            schema["properties"]["attachment"],
            json!({
                "type": "string",
                "description": "read: the art_ id of one attached file, to get its content (text or an image)"
            })
        );
        assert!(!schema["required"]
            .as_array()
            .is_some_and(|fields| fields.contains(&json!("attachment"))));
    }
}

#[test]
fn work_transcript_filter_is_an_optional_string_in_both_tool_schemas() {
    for schema in [
        prefrontal_core_module::codemode_head::input_schema("work").unwrap(),
        prefrontal_core_module::runner_head_tools::input_schema("work").unwrap(),
    ] {
        assert_eq!(schema["properties"]["transcript_filter"]["type"], "string");
        assert!(!schema["required"]
            .as_array()
            .unwrap()
            .contains(&Value::from("transcript_filter")));
    }
}

#[test]
fn work_list_all_filter_is_an_optional_boolean_in_both_tool_schemas() {
    for schema in [
        prefrontal_core_module::codemode_head::input_schema("work").unwrap(),
        prefrontal_core_module::runner_head_tools::input_schema("work").unwrap(),
    ] {
        assert_eq!(schema["properties"]["all"]["type"], "boolean");
        assert!(!schema["required"]
            .as_array()
            .unwrap()
            .contains(&json!("all")));
    }
}

#[test]
fn inbox_list_limit_is_an_optional_integer_in_the_runner_catalog() {
    let schema = prefrontal_core_module::runner_head_tools::input_schema("inbox").unwrap();
    let limit = &schema["properties"]["limit"];
    assert_eq!(limit["type"], "integer");
    assert_eq!(limit["minimum"], 1);
    assert_eq!(
        limit["description"],
        "list: at most this many items, newest first (1 to 25, default 25)."
    );
    assert!(!schema["required"]
        .as_array()
        .unwrap()
        .contains(&json!("limit")));
}

#[test]
fn hire_schema_offers_installed_personas_and_two_catalog_compose_ancestors() {
    let schema = prefrontal_core_module::runner_head_tools::input_schema("hire").unwrap();
    let personas = schema["properties"]["persona"]["oneOf"].as_array().unwrap();
    let installed = personas
        .iter()
        .find(|schema| schema["type"] == "string")
        .unwrap();
    let compose = personas
        .iter()
        .find_map(|schema| schema["properties"].get("compose"))
        .unwrap();
    assert_eq!(installed["pattern"], "^@[^/]+/[^/]+$");
    assert_eq!(
        compose["properties"]["extends"]["enum"],
        json!(["@cortexkit/persona-base", "@cortexkit/persona-swe-head"])
    );
    assert_eq!(
        schema["properties"]["configuration"]["items"]["properties"]["kind"]["enum"],
        json!(["capability", "skill", "flow"])
    );
}

#[test]
fn hire_start_folder_is_an_optional_string() {
    let schema = prefrontal_core_module::runner_head_tools::input_schema("hire").unwrap();
    assert_eq!(schema["properties"]["start_folder"]["type"], "string");
    assert!(!schema["required"]
        .as_array()
        .unwrap()
        .contains(&json!("start_folder")));
}

#[test]
fn board_waits_on_me_is_an_optional_boolean() {
    let schema = prefrontal_core_module::runner_head_tools::input_schema("board").unwrap();
    assert_eq!(schema["properties"]["waits_on_me"]["type"], "boolean");
    assert!(!schema["required"]
        .as_array()
        .unwrap()
        .contains(&Value::from("waits_on_me")));
}

#[test]
fn workspace_contract_is_runner_head_only_and_read_only() {
    let schema = prefrontal_core_module::runner_head_tools::input_schema("workspace").unwrap();
    assert_eq!(schema["additionalProperties"], false);
    assert_eq!(
        schema["properties"]["action"]["enum"],
        json!(["agents", "board", "work", "asks"])
    );
    assert!(!prefrontal_core_module::codemode_head::handles("workspace"));
}

#[test]
fn committed_peer_send_contract_omits_caller_retry_id() {
    let contracts: Vec<HeadToolContract> = serde_json::from_slice(HEAD_TOOL_CONTRACTS).unwrap();
    let contract = contracts
        .iter()
        .find(|value| value.name == "peer_send")
        .unwrap();
    assert_eq!(contract.wire_schema["additionalProperties"], false);
    assert!(contract.wire_schema["properties"].get("send_id").is_none());
}

#[test]
fn committed_athena_contract_unifies_lifecycle_actions_without_experiment_properties() {
    let contracts: Vec<Value> = serde_json::from_slice(HEAD_TOOL_CONTRACTS).unwrap();
    let athena: Vec<_> = contracts
        .iter()
        .filter(|value| value["name"].as_str().unwrap().starts_with("athena"))
        .collect();
    assert_eq!(athena.len(), 1);
    assert_eq!(athena[0]["name"], "athena");
    let schema = &athena[0]["wireSchema"];
    assert_eq!(schema["additionalProperties"], false);
    let properties = &schema["properties"];
    assert_eq!(
        properties["action"]["enum"],
        json!(["start", "list", "show", "pause", "resume", "cancel"])
    );
    assert_eq!(properties["consult_id"]["type"], "string");
    for property in ["mode", "decision", "feedback", "pause", "resume", "cancel"] {
        assert!(properties.get(property).is_none(), "athena.{property}");
    }
}

use super::*;
use crate::persona::manifest::{
    effective_message_tool, effective_options, revision_default_message_tool, revision_options,
    OptionMessageTool,
};

#[tokio::test]
async fn catalog_persona_options_vectors() {
    let vectors: Value = serde_json::from_str(include_str!(
        "../../../../test-vectors/ck-catalog-v1/persona-v2.json"
    ))
    .unwrap();
    let mut option_cases = 0;
    for case in vectors["cases"].as_array().unwrap() {
        let case_name = case["name"].as_str().unwrap();
        if case_name.starts_with("persona_v2_option_") {
            option_cases += 1;
        } else if case_name != "persona_v2_minimal_root" {
            continue;
        }
        let text = case["manifest_text"].as_str().unwrap();
        let manifest: Value = serde_json::from_str(text).unwrap();
        let name = manifest["name"].as_str().unwrap();
        let archive = tar(&[
            ("ck.json", text.as_bytes()),
            ("PROMPT.md", b"# Test-vector persona prompt\n"),
        ]);
        let packages = [pinned(
            name,
            manifest["version"].as_str().unwrap(),
            PackageKind::Persona,
            text.as_bytes().to_vec(),
            archive,
        )];
        let root = root();
        let (reader, _) = check_reader(root.path(), &packages);
        let result = check(&reader, &[packages[0].pin.clone()], &[name]).await;
        let expected = &case["expect"];
        assert_eq!(result["ok"], expected["ok"], "{case_name}: {result}");
        if expected["ok"] == false {
            let refusals = result["refusals"].as_array().unwrap();
            assert_eq!(refusals.len(), 1, "{case_name}: {result}");
            assert_eq!(
                refusals[0]["code"], expected["code"],
                "{case_name}: {result}"
            );
            assert_eq!(
                refusals[0]["detail"]["field"], expected["field"],
                "{case_name}: {result}"
            );
        }
    }
    assert!(option_cases >= 25, "exercise all persona option fixtures");
}

fn reply_style(default: &str) -> Value {
    json!({
        "id": "reply_style",
        "title": "Replies",
        "values": [
            {"id": "while_working", "title": "Answers while working", "message_tool": "say"},
            {"id": "end_of_turn", "title": "Answers at the end of the turn", "message_tool": "notify"}
        ],
        "default": default,
    })
}

const BASE: &str = "@cortexkit/persona-base";
const HEAD: &str = "@cortexkit/persona-swe-head";

fn persona_chain(head_option: Value) -> [TestPackage; 2] {
    [
        persona_with(
            BASE,
            json!({"options": [reply_style("end_of_turn")]}),
            b"Base",
        ),
        persona_with(
            HEAD,
            json!({"extends": BASE, "options": [head_option]}),
            b"Head",
        ),
    ]
}

#[tokio::test]
async fn catalog_persona_options_use_the_child_default() {
    let packages = persona_chain(reply_style("while_working"));
    let pins = packages.each_ref().map(|package| package.pin.clone());
    let root = root();
    let (reader, wire) = check_reader(root.path(), &packages);
    let checked = check(&reader, &pins, &[HEAD]).await;
    assert_eq!(checked["ok"], true, "{checked}");
    let installed = stage_persona(&pins, HEAD, &reader.cache, wire.as_ref()).await;
    let manifest = &installed.revision().payload.manifest;
    let options = revision_options(manifest).unwrap();
    assert_eq!(options.len(), 1);
    assert_eq!(options[0].default, "while_working");
    assert_eq!(revision_default_message_tool(manifest), Some("say"));
    let saved = BTreeMap::from([("reply_style".into(), "end_of_turn".into())]);
    let selected = effective_options(&options, Some(&saved));
    assert_eq!(selected, saved);
    assert_eq!(
        effective_message_tool(&options, &selected),
        OptionMessageTool::Notify
    );
}

#[tokio::test]
async fn composed_persona_uses_verified_dependency_and_preserves_a_legacy_closure() {
    use crate::catalog_install::InstalledPackages;
    use crate::catalog_package_persona::local::{compose, revision, Compose};
    use crate::persona::revision::SourceLayerKind;

    let packages = persona_chain(reply_style("while_working"));
    let pins = packages.each_ref().map(|package| package.pin.clone());
    let root = root();
    let (reader, wire) = check_reader(root.path(), &packages);
    let base = stage_persona(&pins, BASE, &reader.cache, wire.as_ref()).await;
    let snapshot = InstalledPackages::test_composition_base(base);
    assert!(snapshot.persona(BASE).is_none());
    let mut input = Compose {
        name: "review".into(),
        title: "Review".into(),
        summary: "Review fixture".into(),
        extends: "base".into(),
        prompt: "Review fixture prompt".into(),
        options: vec![reply_style("while_working")],
        capabilities: vec![],
        skills: vec![],
        flows: vec![],
    };
    assert_eq!(
        compose(&input, &InstalledPackages::default())
            .unwrap_err()
            .code,
        "persona_not_ready"
    );
    let bytes = compose(&input, &snapshot).unwrap();
    let mut package = bytes.checked_package().unwrap();
    assert_eq!(package.body["extends"], BASE);
    let prepared = revision(&package).unwrap();
    assert_eq!(
        prepared.payload.layers[0].source_kind,
        Some(SourceLayerKind::Catalog)
    );
    assert_eq!(
        prepared.payload.layers[1].source_kind,
        Some(SourceLayerKind::LocalPackage)
    );
    assert_eq!(
        revision_default_message_tool(&prepared.payload.manifest),
        Some("say")
    );
    assert_eq!(
        prepared.templates.render(&json!({})).unwrap(),
        "Base\nReview fixture prompt"
    );
    package.body["extends"] = json!("base");
    assert_eq!(
        revision(&package).unwrap().source_revision_hash,
        prepared.source_revision_hash
    );
    input.extends = "alfonso".into();
    assert_eq!(
        compose(&input, &snapshot).unwrap_err().code,
        "hire_compose_refused"
    );
}

#[tokio::test]
async fn catalog_persona_options_refuse_inherited_title_or_values_changes() {
    for changed in ["title", "value title", "value order", "message_tool"] {
        let mut option = reply_style("end_of_turn");
        match changed {
            "title" => option["title"] = json!("Response timing"),
            "value title" => option["values"][0]["title"] = json!("Answer at once"),
            "value order" => option["values"].as_array_mut().unwrap().reverse(),
            "message_tool" => option["values"][0]["message_tool"] = json!("notify"),
            _ => unreachable!(),
        }
        assert_refusal(
            &persona_chain(option),
            HEAD,
            "persona_layer_option_changed",
            json!({}),
            true,
        )
        .await;
    }
}

#[tokio::test]
async fn catalog_persona_options_refuse_two_options_with_message_tools_across_layers() {
    let mut option = reply_style("while_working");
    option["id"] = json!("follow_up_style");
    assert_refusal(
        &persona_chain(option),
        HEAD,
        "persona_message_tool_conflict",
        json!({}),
        true,
    )
    .await;
}

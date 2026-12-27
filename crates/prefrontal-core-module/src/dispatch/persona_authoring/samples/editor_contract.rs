use super::*;
use crate::dispatch::persona_authoring::PREVIEW;
use prefrontal_core_module::persona_selection_test_support::{
    catalog_fixture, package_pin_from_bytes,
};

const SKILL_MANDATORY: &str = "@example/skill-mandatory";
const SKILL_PINNED: &str = "@example/skill-pinned";
const SKILL_SEARCH: &str = "@example/skill-search";
const FLOW_MANDATORY: &str = "@example/flow-mandatory";
const FLOW_RECOMMENDED: &str = "@example/flow-recommended";
const FLOW_OPTIONAL: &str = "@example/flow-optional";
const SKILL_VERSION: &str = "1.2.0";
const FLOW_VERSION: &str = "2.0.0";

fn rich_create(key: &str, prompt: &str) -> Value {
    let mut request = create(key, "editor-contract", prompt);
    request["capabilities"] = json!([
        {"capability":"editor.mandatory/v1","need":"mandatory"},
        {"capability":"editor.direct/v1","need":"recommended","delivery":"direct"},
        {"capability":"editor.pinned/v1","need":"recommended","delivery":"pinned"},
        {"capability":"editor.search/v1","need":"optional","delivery":"search"}
    ]);
    request["skills"] = json!([
        {"skill":SKILL_MANDATORY,"need":"mandatory"},
        {"skill":SKILL_PINNED,"need":"recommended","delivery":"pinned"},
        {"skill":SKILL_SEARCH,"need":"optional","delivery":"search"}
    ]);
    request["flows"] = json!([
        {"flow":FLOW_MANDATORY,"need":"mandatory"},
        {"flow":FLOW_RECOMMENDED,"need":"recommended"},
        {"flow":FLOW_OPTIONAL,"need":"optional"}
    ]);
    request
}

fn exact_pins() -> Value {
    json!({"packages":{
        (SKILL_MANDATORY):SKILL_VERSION,
        (SKILL_PINNED):SKILL_VERSION,
        (SKILL_SEARCH):SKILL_VERSION,
        (FLOW_MANDATORY):FLOW_VERSION,
        (FLOW_RECOMMENDED):FLOW_VERSION,
        (FLOW_OPTIONAL):FLOW_VERSION
    }})
}

fn preview_params(mut request: Value) -> Value {
    request.as_object_mut().unwrap().remove("request_key");
    request["context"] = json!({
        "model":{"provider":"openai","id":"gpt-5","variant":"default"},
        "harness":{"id":"broca","capabilities":{"steer_native":false,"enqueue_native":true}},
        "config":{"tools":{"mode":"work"},"board":{"enabled":true},"athena":{"enabled":false},
                  "status_line":{"gh":false},"substrates":{"default":"broca","workloads":{}}},
        "tools":{}, "mcp":{}
    });
    request
}

fn skill_pin(root: &std::path::Path, name: &str) -> Value {
    titled_skill_pin(root, name, None)
}

fn titled_skill_pin(root: &std::path::Path, name: &str, title: Option<&str>) -> Value {
    let text =
        b"---\nname: editor-contract\ndescription: Editor contract fixture\n---\n\nTake notes.\n";
    let mut manifest = json!({
        "schema":"ck-package/v1","name":name,"kind":"skill","version":SKILL_VERSION,
        "summary":"Editor contract skill fixture","license":"MIT","source":"https://example.test/",
        "requires":{"capabilities":[],"packages":{}},
        "files":[{"path":"SKILL.md","bytes":text.len(),"sha256":prefrontal_base::catalog_blob::digest(text)}],
        "body":{"entry":"SKILL.md","audience":"developer","scripts":[]}
    });
    if let Some(title) = title {
        manifest["title"] = json!(title);
    }
    package_pin_from_bytes(root, &serde_json::to_vec(&manifest).unwrap(), text, false)
}

fn flow_pin(name: &str) -> Value {
    json!({
        "name":name,"kind":"flow","version":FLOW_VERSION,"root":false,
        "incarnation":"42".repeat(16),"manifest_sha256":"11".repeat(32),
        "archive_sha256":"22".repeat(32),"publisher_fingerprint":"03".repeat(32)
    })
}

async fn install_packages(
    manager: &prefrontal_core_module::manager_runtime::ManagerRuntime,
    root: &std::path::Path,
) {
    let catalog = catalog_fixture(manager, root);
    let pins = [
        skill_pin(root, SKILL_MANDATORY),
        skill_pin(root, SKILL_PINNED),
        skill_pin(root, SKILL_SEARCH),
        flow_pin(FLOW_MANDATORY),
        flow_pin(FLOW_RECOMMENDED),
        flow_pin(FLOW_OPTIONAL),
    ];
    catalog.publish(3, &pins).await;
}

fn assert_field(reply: &Value, field: &str) {
    error(reply, "invalid_params");
    assert_eq!(reply["detail"], json!({"field":field}), "{reply}");
}

/// A new persona can name every installed flow and skill, and needs the exact
/// version of each to save it.
#[tokio::test]
async fn a_new_persona_is_offered_each_installed_flow_and_skill_with_its_version() {
    let (handler, root) = crate::bind_identity_tests::initialized_handler_at();
    let state = handler.state().unwrap();
    install_packages(&state.manager, &root).await;
    let (mut capture, _) = capture_routes(&handler).await;
    let reply = capture
        .try_call("agent.configuration", json!({"newPersona":true}))
        .await;
    for (field, id, names, version) in [
        (
            "flows",
            "package",
            [FLOW_MANDATORY, FLOW_OPTIONAL, FLOW_RECOMMENDED],
            FLOW_VERSION,
        ),
        (
            "skills",
            "id",
            [SKILL_MANDATORY, SKILL_PINNED, SKILL_SEARCH],
            SKILL_VERSION,
        ),
    ] {
        assert_eq!(reply["result"][field], json!([]), "{field}: {reply}");
        let mut offered: Vec<_> = reply["result"]["other"][field]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| (row[id].as_str().unwrap(), row["pin"].clone()))
            .collect();
        offered.sort_by_key(|(name, _)| *name);
        let mut expected = names.map(|name| (name, json!({"version":version})));
        expected.sort_by_key(|(name, _)| *name);
        assert_eq!(offered, expected, "{field}");
    }
    for row in reply["result"]["other"]["skills"].as_array().unwrap() {
        assert_eq!(row["title"], row["id"], "a package without a title");
        assert_eq!(row["summary"], "Editor contract skill fixture");
    }
}

#[tokio::test]
async fn a_skill_is_offered_under_its_packages_title() {
    let (handler, root) = crate::bind_identity_tests::initialized_handler_at();
    let state = handler.state().unwrap();
    let pin = titled_skill_pin(&root, SKILL_SEARCH, Some("Notes"));
    catalog_fixture(&state.manager, &root)
        .publish(3, &[pin])
        .await;
    let (mut capture, _) = capture_routes(&handler).await;
    let reply = capture
        .try_call("agent.configuration", json!({"newPersona":true}))
        .await;
    let offered = &reply["result"]["other"]["skills"];
    assert_eq!(offered[0]["id"], SKILL_SEARCH, "{reply}");
    assert_eq!(offered[0]["title"], "Notes");
}

#[tokio::test]
async fn persona_editor_contract_samples_match_real_handlers() {
    let (handler, root) = crate::bind_identity_tests::initialized_handler_at();
    let state = handler.state().unwrap();
    install_packages(&state.manager, &root).await;
    let (mut capture, _) = capture_routes(&handler).await;

    let create_request = rich_create("editor-create", "Editor contract version one.\n");
    let created = capture
        .call("create-rich", SAVE, create_request.clone())
        .await["result"]
        .clone();
    assert_eq!(created["version"], 1);
    let created_read = capture
        .call("create-read", READ, json!({"digest":created["digest"]}))
        .await["result"]
        .clone();
    assert_eq!(created_read["requires"], exact_pins());
    assert_eq!(
        created_read["body"]["capabilities"],
        create_request["capabilities"]
    );
    assert_eq!(created_read["body"]["skills"], create_request["skills"]);
    assert_eq!(created_read["body"]["flows"], create_request["flows"]);

    let create_retry = capture
        .call("create-identical-retry", SAVE, create_request.clone())
        .await;
    assert_eq!(create_retry["result"], created);
    assert_eq!(state.store.private_personas().unwrap().len(), 1);

    let create_preview = capture
        .call(
            "preview-create-rich",
            PREVIEW,
            preview_params(create_request.clone()),
        )
        .await;
    assert_eq!(
        create_preview["result"]["instructions"],
        "Editor contract version one."
    );

    let mut create_ranged = rich_create("editor-create-ranged", "Ranged create.\n");
    create_ranged["requires"] = json!({"packages":{(SKILL_PINNED):"^1.2.0"}});
    let reply = capture
        .call("create-ranged-pin-refused", SAVE, create_ranged.clone())
        .await;
    assert_field(&reply, "requires");
    let reply = capture
        .call(
            "preview-create-ranged-pin-refused",
            PREVIEW,
            preview_params(create_ranged),
        )
        .await;
    assert_field(&reply, "requires");

    let mut bad_skill = rich_create("editor-bad-skill", "Bad skill.\n");
    bad_skill["slug"] = json!("bad-skill");
    bad_skill["skills"][1]["delivery"] = json!("direct");
    let reply = capture
        .call("create-malformed-skill", SAVE, bad_skill)
        .await;
    assert_field(&reply, "body.skills[].delivery");

    let mut bad_flow = rich_create("unused", "Bad flow.\n");
    bad_flow["flows"][0]["need"] = json!("required");
    let reply = capture
        .call("preview-malformed-flow", PREVIEW, preview_params(bad_flow))
        .await;
    assert_field(&reply, "body.flows[].need");

    let edit_request = edit(
        "editor-edit",
        &created_read,
        "Editor contract version two.\n",
    );
    let edit_preview = capture
        .call(
            "preview-edit-exact-pins",
            PREVIEW,
            preview_params(edit_request.clone()),
        )
        .await;
    assert_eq!(
        edit_preview["result"]["instructions"],
        "Editor contract version two."
    );

    let mut edit_ranged = edit_request.clone();
    edit_ranged["request_key"] = json!("editor-edit-ranged");
    edit_ranged["requires"]["packages"][SKILL_PINNED] = json!("^1.2.0");
    let reply = capture
        .call("edit-ranged-pin-refused", SAVE, edit_ranged.clone())
        .await;
    assert_field(&reply, "requires.packages");
    let reply = capture
        .call(
            "preview-edit-ranged-pin-refused",
            PREVIEW,
            preview_params(edit_ranged),
        )
        .await;
    assert_field(&reply, "requires.packages");

    let mut bad_capability = edit_request.clone();
    bad_capability["request_key"] = json!("editor-bad-capability");
    bad_capability["body"]["capabilities"][0]["need"] = json!("required");
    let reply = capture
        .call("edit-malformed-capability", SAVE, bad_capability)
        .await;
    assert_field(&reply, "body.capabilities[].need");

    let mut integer_version = edit_request.clone();
    integer_version["request_key"] = json!("editor-integer-version");
    integer_version["version"] = json!(1);
    let reply = capture
        .call("edit-integer-version-refused", SAVE, integer_version)
        .await;
    assert_field(&reply, "version");

    let edited = capture
        .call("edit-exact-pins", SAVE, edit_request.clone())
        .await["result"]
        .clone();
    assert_eq!(edited["version"], 2);
    let edit_retry = capture
        .call("edit-identical-retry", SAVE, edit_request)
        .await;
    assert_eq!(edit_retry["result"], edited);
    assert_eq!(state.store.private_personas().unwrap().len(), 2);

    let stale_request = edit(
        "editor-stale",
        &created_read,
        "This attempt uses the old digest.\n",
    );
    let stale = capture.call("edit-stale-digest", SAVE, stale_request).await;
    error(&stale, "persona_edit_stale");
    assert_eq!(
        stale["detail"],
        json!({
            "digest":created["digest"],
            "latest_digest":edited["digest"],
            "latest_version":2,
            "causes":[{"code":"persona_edited_meanwhile", "group":"input", "started":"no"}]
        })
    );

    let delete_request = json!({"request_key":"editor-delete","digest":created["digest"]});
    let deleted = capture
        .call("delete-old-version", DELETE, delete_request.clone())
        .await;
    assert_eq!(deleted["result"], json!({"digest":created["digest"]}));
    let delete_retry = capture
        .call("delete-identical-retry", DELETE, delete_request)
        .await;
    assert_eq!(delete_retry, deleted);
    assert_eq!(state.store.private_personas().unwrap().len(), 1);

    let missing = capture
        .call(
            "read-deleted-version",
            READ,
            json!({"digest":created["digest"]}),
        )
        .await;
    error(&missing, "private_persona_missing");
    let surviving = capture
        .call(
            "read-surviving-lineage",
            READ,
            json!({"digest":edited["digest"]}),
        )
        .await["result"]
        .clone();
    assert_eq!(surviving["version"], 2);
    assert_eq!(surviving["latest"], true);
    assert_eq!(surviving["lineage"], created_read["lineage"]);
    assert_eq!(surviving["edited_from"], Value::Null);

    let mut vocabularies = BTreeMap::new();
    for sample in capture.samples.values_mut() {
        if sample["request"]["method"] != PREVIEW {
            continue;
        }
        if let Some(Value::Object(fields)) = sample["reply"].get_mut("result") {
            let target = fields["target"].as_str().unwrap().to_owned();
            let vocabulary = fields
                .insert(
                    "vocabulary".into(),
                    json!({"$ref":format!("#/vocabularies/{target}")}),
                )
                .unwrap();
            if let Some(previous) = vocabularies.insert(target, vocabulary.clone()) {
                assert_eq!(previous, vocabulary);
            }
        }
    }
    let actual = json!({
        "schema":"persona-authoring-v1",
        "samples":capture.samples,
        "vocabularies":vocabularies
    });
    if let Some(path) = std::env::var_os("PERSONA_EDITOR_CONTRACT_VECTORS_OUTPUT") {
        std::fs::write(
            path,
            format!("{}\n", serde_json::to_string_pretty(&actual).unwrap()),
        )
        .unwrap();
    } else {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors/persona-authoring-v1/editor-contract.json");
        let expected: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        assert_eq!(actual, expected);
    }
}

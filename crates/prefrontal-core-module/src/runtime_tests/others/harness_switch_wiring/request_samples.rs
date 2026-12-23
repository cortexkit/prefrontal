use super::*;

const V3: &str = "harness-switch-ops-v3";
const SEALED: &str = "move-onto-broca-1204";
const PAGED: &str = "broca-import-moves-paged-v1";

fn sample(set: &str, file: &str) -> Value {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors")
        .join(set)
        .join(file);
    serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
}

fn assert_request(call: &Call, sample: &Value) {
    assert_eq!(
        &json!({"method":call.method,"params":call.params}),
        sample,
        "{}",
        call.method
    );
}

pub(super) fn assert_cutover_requests(
    calls: &[Call],
    row: &HarnessSwitch,
    done_prompt: Option<&str>,
) {
    let find = |method: &str| calls.iter().find(|call| call.method == method).unwrap();
    let destination = row.destination.as_ref().unwrap();
    assert_request(
        find("harness_move.freeze"),
        &sample(V3, "freeze-idle.request.json"),
    );
    if matches!(row.target_harness.as_str(), "broca" | "claude-code") {
        let mut translate = sample(
            V3,
            if row.target_harness == BROCA {
                "broca-translate.request.json"
            } else {
                "translate.request.json"
            },
        );
        translate["params"]["through_mid"] = json!("summarized");
        translate["params"]["model"] = row.target_model.clone();
        if row.target_harness == "claude-code" {
            translate["params"]["session_name"] = json!(destination.native_session);
        }
        assert_request(find("harness_move.translate"), &translate);
    }
    let mut view = if row.target_harness == BROCA {
        sample(SEALED, "session.install_view.checked.request.json")
    } else {
        let mut view = sample(V3, "install-view.request.json");
        view["params"]["session_id_new"] = json!(destination.native_session);
        view
    };
    view["params"]["view"] = json!({"checkpoint":"moved"});
    view["params"]["tag_checkpoint"] = json!(1);
    assert_request(find(view["method"].as_str().unwrap()), &view);

    if row.target_harness != BROCA {
        return;
    }
    let mut import = sample(SEALED, "session.import.sealed.request.json");
    let params = &mut import["params"];
    let paged = sample(PAGED, "session.import.paged_first.request.json");
    // The cursor bounds the inline rows, not the sealed list used for the move.
    assert_eq!(paged["params"]["moves_from"], json!(0));
    params["moves_from"] = paged["params"]["moves_from"].clone();
    for (field, value) in [
        ("harness", json!("opencode2")),
        ("path", json!("/fake/export")),
        ("session", json!("export")),
        ("sha256", json!("b".repeat(64))),
    ] {
        assert!(paged["params"]["source"].get(field).is_some());
        params["source"][field] = value;
    }
    params["import_id"] = json!(row.id);
    // Model Runner requires `origin` and records where the history came from.
    params["origin"]["source_ref"] = json!("thalamus:export");
    params["tag_floor"] = json!(1);
    params["move_list"]["model"] = row.target_model.clone();
    params["move_list"]["reader"] = json!(CONTEXT);
    params["move_list"]["source_map"]["path"] = json!("/fake/export-map");
    params["move_list"]["source_map"]["sha256"] = json!("c".repeat(64));
    assert_request(find("session.import"), &import);

    let mut send = sample(SEALED, "session.send.matching_move.request.json");
    send["params"]["model"] = row.target_model.clone();
    send["params"]["plan"] = destination.plan.clone();
    send["params"]["prompt"] = json!(done_prompt.unwrap());
    send["params"]["send_id"] = json!(format!("{}:first", row.id));
    assert_request(find("session.send"), &send);
}

pub(super) fn assert_abort_request(call: &Call) {
    assert_request(call, &sample(V3, "abort-hold-only.request.json"));
}

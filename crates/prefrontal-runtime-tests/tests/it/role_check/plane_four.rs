#![allow(dead_code)]
use module::persona::wire::{OP_CHECK, OP_RENDER};
use prefrontal_core_module as module;
include!("../../../../prefrontal-core-module/tests/support/persona_plane_four.rs");

#[test]
fn review_renamed_directory_preserves_active_project_override() {
    let e = Env::new("renamed-root");
    e.agent("head", "project-one");
    e.bind("head", &e.project);
    e.source(&e.project, "PROJECT_OVERRIDE");
    let initial = e.flush();
    assert!(initial.get("error").is_none(), "{initial}");
    let before = e
        .store
        .active_persona_revision("agent:head")
        .unwrap()
        .unwrap();
    let check = e.dispatch(
        OP_CHECK,
        json!({"kind":"agent","selector":"global"}),
        "operator",
    );
    assert!(
        check["roles"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row["target"] == "agent:head" && row["status"] == "valid"),
        "{check}"
    );
    std::fs::rename(&e.project, e.root.join("project-renamed")).unwrap();
    let reply = e.flush();
    let after = e
        .store
        .active_persona_revision("agent:head")
        .unwrap()
        .unwrap();
    let mut historical = agent_request("head");
    historical.as_object_mut().unwrap().remove("correlation");
    historical["selector"] = json!({"source_revision_hash":after});
    let served = e.dispatch(OP_RENDER, historical, "operator");
    assert_eq!(after,before,"an absent registered directory must skip the target, not activate a lower-layer replacement");
    assert_eq!(reply["skipped"][0]["code"], "project_directory_absent");
    assert_eq!(served["bytes_utf8"], "PROJECT_OVERRIDE");
    let check = e.dispatch(
        OP_CHECK,
        json!({"kind":"agent","selector":"global"}),
        "operator",
    );
    assert!(
        check.to_string().contains("project_directory_absent"),
        "{check}"
    );
    let mut preview = agent_request("head");
    preview.as_object_mut().unwrap().remove("correlation");
    preview["selector"] = json!({"staged":true});
    let preview = e.dispatch(persona::wire::OP_RENDER, preview, "operator");
    assert!(preview.get("error").is_some(), "{preview}");
    std::fs::write(&e.project, "not a directory").unwrap();
    assert_eq!(e.flush()["skipped"][0]["code"], "project_directory_absent");
    std::fs::remove_file(&e.project).unwrap();
    std::fs::create_dir(&e.project).unwrap();
    let empty = e.flush();
    assert_eq!(
        empty["failed"][0]["code"], "persona_unknown_role",
        "{empty}"
    );
    assert_eq!(
        e.store
            .active_persona_revision("agent:head")
            .unwrap()
            .as_deref(),
        Some(before.as_str())
    );
}

#[test]
fn review_store_failure_preserves_flush_target_partition() {
    let e = Env::new("flush-error-partition");
    for (id, project) in [
        ("a-good", "p-a"),
        ("b-good", "p-b"),
        ("c-missing", "p-c"),
        ("d-invalid", "p-d"),
    ] {
        e.agent(id, project);
    }
    for id in ["a-good", "b-good", "d-invalid"] {
        e.bind(id, &e.project);
    }
    e.source(&e.project, "VALID");
    let invalid = e
        .home
        .join(".config/cortexkit/agents/d-invalid/personas/cortexkit.persona-swe-head");
    std::fs::create_dir_all(&invalid).unwrap();
    std::fs::write(
        invalid.join("PERSONA.md"),
        "---\nunknown_field: true\n---\nINVALID",
    )
    .unwrap();
    e.sql("CREATE TRIGGER fail_second_target BEFORE INSERT ON persona_active_revision WHEN NEW.target = 'agent:b-good' BEGIN SELECT RAISE(ABORT, 'review injected second pointer failure'); END;");
    let before = e.store.persona_ledger_counts().unwrap();
    let reply = e.flush();
    assert_eq!(reply["error"]["code"], "persona_store_failure", "{reply}");
    assert_eq!(
        before,
        e.store.persona_ledger_counts().unwrap(),
        "the activation transaction must roll back"
    );
    let report = &reply["error"]["details"];
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../prefrontal-core-module/tests/fixtures/persona-flush-rollback.json"
    ))
    .unwrap();
    for (key, value) in fixture.as_object().unwrap() {
        if key != "skipped" {
            assert_eq!(&report[key], value, "wire detail {key}");
        }
    }
    assert_eq!(
        report["skipped"],
        json!([{"target":"agent:c-missing","code":"project_directory_absent"},{"target":"agent:test-operator","code":"project_directory_absent"}]),
        "a store failure must not erase the already-computed target partition"
    );
    assert!(report["failed"]
        .as_array()
        .unwrap()
        .iter()
        .any(|row| row["target"] == "agent:d-invalid"));
    assert_eq!(report["resolved"], json!([]));
    assert_eq!(
        report["rolled_back"],
        json!([{"target":"agent:a-good","status":"rolled_back"},{"target":"agent:b-good","status":"rolled_back"}])
    );
    assert_eq!(reply["error"]["retryable"], true);
    assert!(reply["error"]["message"]
        .as_str()
        .unwrap()
        .contains("review injected second pointer failure"));
}

// A self-referential Unix symlink makes directory resolution fail.
#[cfg(unix)]
#[test]
fn unreadable_root_is_a_retryable_target_failure() {
    let e = Env::new("unreadable-root");
    e.agent("head", "project-one");
    let loop_path = e.root.join("loop");
    std::os::unix::fs::symlink(&loop_path, &loop_path).unwrap();
    e.bind("head", &loop_path);
    let reply = e.flush();
    assert_eq!(
        reply["failed"][0]["code"], "project_directory_unreadable",
        "{reply}"
    );
    assert_eq!(reply["failed"][0]["retryable"], true);
    assert_eq!(reply["resolved"], json!([]));
}

#[test]
fn root_lookup_store_error_preserves_other_target_results() {
    let e = Env::new("lookup-error");
    e.agent("a-good", "p-a");
    e.agent("b-error", "p-b");
    e.agent("c-missing", "p-c");
    e.bind("a-good", &e.project);
    e.bind("b-error", &e.project);
    e.source(&e.project, "VALID");
    e.sql("PRAGMA ignore_check_constraints=ON; UPDATE agent_placement SET roots_json=X'ff' WHERE project_id='p-b'");
    let reply = e.flush();
    assert_eq!(reply["resolved"], json!(["agent:a-good"]), "{reply}");
    assert_eq!(reply["failed"][0]["target"], "agent:b-error");
    assert_eq!(reply["failed"][0]["code"], "persona_store_failure");
    assert_eq!(reply["failed"][0]["retryable"], true);
    assert_eq!(
        reply["skipped"],
        json!([{"target":"agent:c-missing","code":"project_directory_absent"},{"target":"agent:test-operator","code":"project_directory_absent"}])
    );
}

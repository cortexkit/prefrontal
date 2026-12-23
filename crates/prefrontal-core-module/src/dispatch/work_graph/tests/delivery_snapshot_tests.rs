use super::*;
use prefrontal_core_store::delivery_snapshot::NewDeliverySnapshot;

#[test]
fn delivery_snapshot_read_has_a_typed_absence() {
    let store = fresh_store("delivery-snapshot-absent.db");
    let error = dispatch(
        "delivery_snapshot",
        json!({ "work_item_id": "wi_missing", "generation": 1 }),
        &store,
    )
    .unwrap_err();
    assert_eq!(error.code, "delivery_snapshot_absent");
}

#[test]
fn delivery_snapshot_read_returns_stored_frozen_fields() {
    let store = fresh_store("delivery-snapshot-read.db");
    store
        .insert_delivery_snapshot(&NewDeliverySnapshot {
            work_item_id: "wi_snapshot".into(),
            execution_generation: 1,
            base_sha: "base".into(),
            head_sha: "head".into(),
            changed_paths_json:
                r#"[{"path":"actual.rs","additions":1,"deletions":0,"binary":false}]"#.into(),
            gate_entries_json: r#"[{"name":"test","command":"cargo test","raw_output":[0,255]}]"#
                .into(),
            skip_reasons_json: "[]".into(),
            hydration_manifest_json: None,
            internal_docs_json: "[]".into(),
            file_fence_json: "[]".into(),
            acceptance_criteria_text: "tests pass".into(),
            symbol_outline_json: None,
            policy_digest: "digest".into(),
            built_at_ms: 10,
        })
        .unwrap();
    let read = dispatch(
        "delivery_snapshot",
        json!({ "work_item_id": "wi_snapshot", "generation": 1 }),
        &store,
    )
    .unwrap();
    assert_eq!(read["changedPaths"][0]["path"], "actual.rs");
    assert_eq!(read["gateEntries"][0]["raw_output"], json!([0, 255]));
    assert!(read["hydrationManifest"].is_null());
}

#[test]
fn archive_snapshot_public_query_returns_frozen_body() {
    let (store, path) = fresh_store_with_path("archive-snapshot-public.db");
    let writer = rusqlite::Connection::open(path).unwrap();
    writer.execute("INSERT INTO work_items(id,type,title,created_at,updated_at) VALUES ('wi_archive','task','archive',1,1)",[]).unwrap();
    drop(writer);
    let docs = json!([{"path":".cortexkit/internal-docs/report.md","size":20,"content_base64":"ZnJvemVuIGF1ZGl0IHJlcG9ydAo="}]);
    store
        .insert_delivery_snapshot(&NewDeliverySnapshot {
            work_item_id: "wi_archive".into(),
            execution_generation: 1,
            base_sha: "base".into(),
            head_sha: "head".into(),
            changed_paths_json: "[]".into(),
            gate_entries_json: "[]".into(),
            skip_reasons_json: "[]".into(),
            hydration_manifest_json: None,
            internal_docs_json: docs.to_string(),
            file_fence_json: "[]".into(),
            acceptance_criteria_text: String::new(),
            symbol_outline_json: None,
            policy_digest: "digest".into(),
            built_at_ms: 1,
        })
        .unwrap();
    assert_eq!(
        store
            .archive_snapshot_reader_fixture("wi_archive")
            .unwrap()
            .moved,
        1
    );
    let read = dispatch(
        "delivery_snapshot",
        json!({"work_item_id":"wi_archive","generation":1}),
        &store,
    )
    .unwrap();
    assert_eq!(read["internalDocs"], docs);
}

#[test]
fn delivery_snapshot_read_preserves_legacy_and_restricted_hydration_membership() {
    let store = fresh_store("delivery-snapshot-hydration-read.db");
    for (generation, manifest) in [
        (
            1,
            json!({"version":1,"roots":["context"],"files":{"actual.rs":"copied","unrelated.txt":"unused"}}),
        ),
        (
            2,
            json!({"version":1,"roots":["context"],"files":{"actual.rs":"copied"},"fullManifest":{"sha256":"digest","bytes":10000,"counts":{"files":2}}}),
        ),
    ] {
        store
            .insert_delivery_snapshot(&NewDeliverySnapshot {
                work_item_id: "wi_hydration".into(),
                execution_generation: generation,
                base_sha: "base".into(),
                head_sha: "head".into(),
                changed_paths_json: r#"[{"path":"actual.rs"},{"path":"authored.rs"}]"#.into(),
                gate_entries_json: "[]".into(),
                skip_reasons_json: "[]".into(),
                hydration_manifest_json: Some(manifest.to_string()),
                internal_docs_json: "[]".into(),
                file_fence_json: "[]".into(),
                acceptance_criteria_text: "".into(),
                symbol_outline_json: None,
                policy_digest: "digest".into(),
                built_at_ms: 10,
            })
            .unwrap();
        let read = dispatch(
            "delivery_snapshot",
            json!({"work_item_id":"wi_hydration","generation":generation}),
            &store,
        )
        .unwrap();
        assert_eq!(read["hydrationManifest"], manifest);
        assert_eq!(read["hydrationManifest"]["files"]["actual.rs"], "copied");
        assert!(read["hydrationManifest"]["files"]
            .get("authored.rs")
            .is_none());
    }
}

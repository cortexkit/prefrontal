use super::*;
use prefrontal_core_store::delivery_snapshot::NewDeliverySnapshot;

#[test]
fn an_archived_snapshot_returns_its_frozen_body() {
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
    let read = store
        .get_delivery_snapshot("wi_archive", 1)
        .unwrap()
        .unwrap();
    let read_docs: Value = serde_json::from_str(&read.internal_docs_json).unwrap();
    assert_eq!(read_docs, docs);
}

use prefrontal_campaign::spec::slice_evidence::{plan, resolve, RootDirectory};
use prefrontal_core_store::work_graph_fixtures::spec_test::SpecCampaignFixture;
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests};
use prefrontal_test_support::ScratchDir;
use rusqlite::{params, Connection};
use serde_json::json;
use sha2::{Digest, Sha256};

#[test]
fn slice_evidence_reads_only_frozen_include_units() {
    let scratch = ScratchDir::new("slice-evidence-includes");
    let db = scratch.path().join("store.db");
    let store =
        open_migrated_for_tests(&dev_descriptor("slice-evidence", db.to_string_lossy())).unwrap();
    let campaign_id = "ct_slice_evidence";
    let roots = RootDirectory {
        own: scratch.path().into(),
        named: Default::default(),
        registry_gap: None,
    };
    SpecCampaignFixture {
        campaign_id: campaign_id.into(),
        caller_kind: "primary".into(),
        caller_session: None,
        caller_directory: scratch.path().to_string_lossy().into_owned(),
        prompt_json: "{}".into(),
        resolved_scope_json: "{}".into(),
        roster_json: "[]".into(),
        selection_mode: "roster".into(),
        effective_config_json: None,
        available_models_json: "[]".into(),
        exclude_route_keys_json: "[]".into(),
        subscription_keys_json: "[]".into(),
        caller_provider_id: "provider".into(),
        panel_context: None,
        caller_harness: None,
        caller_identity: None,
    }
    .seed(&store, 1)
    .unwrap();
    let conn = Connection::open(db).unwrap();
    conn.execute("INSERT INTO work_items (id,type,title,status,created_at,updated_at,campaign_id,campaign_revision,campaign_role)
                  VALUES ('slice','task','Slice','open',1,1,?1,1,'s1')", [campaign_id]).unwrap();
    let insert = |seq: i64, id: &str, kind: &str, body: &str| {
        conn.execute("INSERT INTO consult_evidence (consult_id,unit_id,unit_seq,kind,unit_json,producer_key,source_fingerprint,created_at)
                      VALUES (?1,?2,?3,?4,?5,'fixture',?2,1)", params![campaign_id,id,seq,kind,body]).unwrap();
    };
    // Neither the empty nor the populated manifest should decode this body.
    insert(1, "unrelated", "snippet", "{}");
    let before = store.connection_access_call_count();
    let empty = resolve(plan(&store, "slice").unwrap().unwrap(), &roots, 3);
    let empty_reads = store.connection_access_call_count() - before;
    assert!(empty.files.is_empty() && empty.brief_gaps().is_empty());

    let digest = |text: &str| format!("{:x}", Sha256::digest(text.as_bytes()));
    let include = |id, text: &str| {
        json!({
        "id":id,"kind":"include","path":"src/one.rs","sha256":digest(text),
        "text":text,"bytes":text.len(),"source":{"tool":"fixture","args":{}},"gatheredAtGitHead":""
    }).to_string()
    };
    insert(2, "original", "include", &include("original", "abcdef"));
    insert(3, "replacement", "include", &include("replacement", "new"));
    conn.execute("UPDATE consult_evidence SET superseded_by='replacement' WHERE consult_id=?1 AND unit_id='original'", [campaign_id]).unwrap();
    let manifest = |bytes| {
        json!([
            {"path":"src/one.rs","sha256":digest("abcdef"),"bytes":bytes},
            {"path":"src/one.rs","sha256":digest("not in package"),"bytes":14}
        ])
        .to_string()
    };
    let store_manifest = |bytes| {
        conn.execute(
            "UPDATE consult SET evidence_includes_json=?2 WHERE consult_id=?1",
            params![campaign_id, manifest(bytes)],
        )
        .unwrap();
    };
    store_manifest(6);
    let before = store.connection_access_call_count();
    let evidence = resolve(plan(&store, "slice").unwrap().unwrap(), &roots, 3);
    assert_eq!(
        store.connection_access_call_count() - before,
        empty_reads + 1
    );
    assert_eq!(
        store.verdict_basis_reads_for_test()[2],
        0,
        "no full package reads"
    );
    assert_eq!(evidence.files.len(), 1);
    assert_eq!(evidence.files[0].path, "src/one.rs");
    assert_eq!(evidence.files[0].bytes, b"abc");
    assert_eq!(
        evidence.files[0].provenance["truncated"]["originalBytes"],
        6
    );
    assert_eq!(evidence.files[0].provenance["sha256"], digest("abc"));
    assert_eq!(evidence.unresolved.len(), 1);
    let gaps = evidence.brief_gaps();
    assert!(gaps.contains("holds no bytes for this include"), "{gaps}");
    assert!(
        gaps.contains("Truncated by the per-slice evidence cap"),
        "{gaps}"
    );

    store_manifest(5);
    assert_eq!(
        plan(&store, "slice").err().unwrap(),
        "frozen evidence is incomplete or corrupt: src/one.rs"
    );
}

//! SQLite bindings for the spec-campaign lifecycle: session-side status
//! mutation is refused for campaign-owned items.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use prefrontal_core::work_graph::store::WorkGraphStore;
use prefrontal_core::work_graph::types::{MintGraphInput, MintSliceInput, RigorLevel};
use prefrontal_core_store::{dev_descriptor, AlfonsoCoreStore};

static NEXT_DB: AtomicU64 = AtomicU64::new(0);

const CAMPAIGN_ID: &str = "ct_00000000-0000-4000-8000-000000000101";

fn fresh_store() -> (PathBuf, AlfonsoCoreStore) {
    let serial = NEXT_DB.fetch_add(1, Ordering::Relaxed);
    // nanos: cross-run uniqueness under pid reuse
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .subsec_nanos();
    let directory = prefrontal_core_store::scratch_root().join(format!(
        "campaign-contract-bindings-{}-{nanos}-{serial}",
        std::process::id()
    ));
    std::fs::create_dir_all(&directory).unwrap();
    let database = directory.join("contracts.db");
    let store = prefrontal_core_store::open_migrated_for_tests(&dev_descriptor(
        "alfonso-contract-bindings",
        database.to_string_lossy().to_string(),
    ))
    .unwrap();
    (database, store)
}

#[test]
fn campaign_items_use_the_privileged_dispatch_fence() {
    let (_database, store) = fresh_store();
    store
        .mint_graph(&MintGraphInput {
            campaign_id: CAMPAIGN_ID.to_string(),
            revision: 4,
            rigor: RigorLevel::R2,
            epic_title: "Contract graph".to_string(),
            spec_document_ref: "draft.md".to_string(),
            slices: vec![MintSliceInput {
                title: "S1".to_string(),
                acceptance_criteria: vec!["contract evidence exists".to_string()],
                dependencies: vec![],
                file_fence: vec!["src/owned.rs".to_string()],
                description: None,
            }],
        })
        .unwrap();

    let item_id = format!("wi:{CAMPAIGN_ID}:4:s1");
    let error = store
        .set_status(
            &item_id,
            prefrontal_core::work_graph::types::WorkItemStatus::Open,
        )
        .expect_err("session-side status mutation must remain fenced");
    assert!(error.0.contains("campaign_owned"));
}

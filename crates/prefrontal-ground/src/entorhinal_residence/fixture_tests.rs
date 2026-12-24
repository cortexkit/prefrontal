//! A follower over a scratch store, and a session service with one fixed answer.

use super::*;
use subc_protocol::ErrorBody;

pub struct Service(pub Result<Vec<u8>, ErrorBody>);

#[async_trait::async_trait]
impl SessionService for Service {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, ErrorBody> {
        assert_eq!(method, MANY);
        assert!(params["agentIds"].as_array().unwrap().len() <= 64);
        self.0.clone()
    }
}

pub fn follower_with_heads(heads: &[(&str, &str)]) -> (tempfile::TempDir, Follower) {
    let root = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let store = Arc::new(
        prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
            "residence-follow",
            root.path().join("store.db").to_string_lossy(),
        ))
        .unwrap(),
    );
    for &(id, session) in heads {
        store
            .register_inbox_test_head(id, "opencode", session)
            .unwrap();
    }
    (root, Follower::new(store, Arc::default()))
}

pub async fn snapshot_for_test(store: Arc<AlfonsoCoreStore>, service: &dyn SessionService) {
    Follower::new(store, Arc::default())
        .snapshot(service)
        .await
        .unwrap();
}

use super::*;
use prefrontal_core_store::entorhinal_residence::EntorhinalResidence;
use std::sync::Mutex;

#[derive(Default)]
struct MemoryKv(Mutex<BTreeMap<String, Vec<u8>>>);

#[async_trait]
impl Kv for MemoryKv {
    async fn keys(&self) -> Result<Vec<String>, String> {
        Ok(self.0.lock().unwrap().keys().cloned().collect())
    }
    async fn put(&self, key: &str, value: Vec<u8>) -> Result<(), String> {
        self.0.lock().unwrap().insert(key.into(), value);
        Ok(())
    }
    async fn delete(&self, key: &str) -> Result<(), String> {
        self.0.lock().unwrap().remove(key);
        Ok(())
    }
}

#[tokio::test]
async fn entorhinal_remote_hold_removes_liveness_and_blocks_republication_until_return() {
    let root = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let store = Arc::new(
        prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
            "residence-liveness",
            root.path().join("store.db").to_string_lossy(),
        ))
        .unwrap(),
    );
    store
        .register_inbox_test_head("agent_head", "opencode", "session")
        .unwrap();
    let kv = Arc::new(MemoryKv::default());
    let mut worker = Worker::new(store.clone());
    worker.kv = Some(kv.clone());
    let entry = SessionLivenessEntry {
        session_id: "session".into(),
        harness: "opencode".into(),
        project_id_hint: None,
        canonical_root: "/project".into(),
        state: SessionLivenessState::Idle,
        last_activity_ms: 10,
    };
    let session_key = key(&entry).unwrap();
    worker.observe(entry.clone()).await.unwrap();
    assert!(kv.0.lock().unwrap().contains_key(&session_key));
    let mut claim = EntorhinalResidence {
        agent_id: "agent_head".into(),
        status: "held_elsewhere".into(),
        holder: Some("other".into()),
        holder_box: None,
        holder_name: None,
        epoch: 1,
        observed_at_ms: 11,
    };
    store.record_entorhinal_residence(&claim).unwrap();
    worker.reconcile().await.unwrap();
    worker.put_marker().await.unwrap();
    assert!(!kv.0.lock().unwrap().contains_key(&session_key));
    worker.observe(entry.clone()).await.unwrap();
    assert!(!kv.0.lock().unwrap().contains_key(&session_key));
    let marker: serde_json::Value =
        serde_json::from_slice(kv.0.lock().unwrap().get(RECONCILED_KEY).unwrap()).unwrap();
    assert_eq!(marker["sessions"], 0);
    claim.status = "held_here".into();
    claim.epoch = 2;
    store.record_entorhinal_residence(&claim).unwrap();
    worker.reconcile().await.unwrap();
    assert!(kv.0.lock().unwrap().contains_key(&session_key));
}

/// Entorhinal names this computer again when the way back starts, and then waits
/// for the old session here to be gone before it takes the head in.
#[tokio::test]
async fn a_head_on_its_way_back_is_not_reported_until_it_has_arrived() {
    let root = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let path = root.path().join("store.db");
    let store = Arc::new(
        prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
            "residence-liveness-return",
            path.to_string_lossy(),
        ))
        .unwrap(),
    );
    store
        .register_inbox_test_head("agent_head", "broca", "session")
        .unwrap();
    let kv = Arc::new(MemoryKv::default());
    let mut worker = Worker::new(store.clone());
    worker.kv = Some(kv.clone());
    let entry = SessionLivenessEntry {
        session_id: "session".into(),
        harness: "broca".into(),
        project_id_hint: None,
        canonical_root: "/project".into(),
        state: SessionLivenessState::Idle,
        last_activity_ms: 10,
    };
    let session_key = key(&entry).unwrap();
    worker.observe(entry).await.unwrap();
    let connection = rusqlite::Connection::open(&path).unwrap();
    connection
        .execute_batch(
            "PRAGMA foreign_keys=OFF;
             INSERT INTO agent_move_tombstone(agent_id,cut_id,destination_machine_id)
             VALUES('agent_head','cut-away','other-machine');",
        )
        .unwrap();
    let mut claim = EntorhinalResidence {
        agent_id: "agent_head".into(),
        status: "held_elsewhere".into(),
        holder: Some("other".into()),
        holder_box: None,
        holder_name: None,
        epoch: 1,
        observed_at_ms: 11,
    };
    for (status, epoch) in [("held_elsewhere", 1), ("held_here", 2)] {
        claim.status = status.into();
        claim.epoch = epoch;
        store.record_entorhinal_residence(&claim).unwrap();
        worker.refresh_projects(false).await.unwrap();
        assert!(!kv.0.lock().unwrap().contains_key(&session_key), "{status}");
    }
    connection
        .execute("DELETE FROM agent_move_tombstone", [])
        .unwrap();
    worker.refresh_projects(false).await.unwrap();
    assert!(kv.0.lock().unwrap().contains_key(&session_key));
}

// A placement wake rewrites only sessions whose project or claim changed, so a
// claim moving away or back must count as a change on its own.
#[tokio::test]
async fn placement_wake_follows_a_claim_change_without_a_full_reconcile() {
    let root = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let store = Arc::new(
        prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
            "residence-liveness-wake",
            root.path().join("store.db").to_string_lossy(),
        ))
        .unwrap(),
    );
    store
        .register_inbox_test_head("agent_head", "broca", "ses_current")
        .unwrap();
    store
        .record_runner_head_plan(
            &prefrontal_core_store::runner_head::RunnerHeadBinding {
                agent_id: "agent_head".into(),
                runner_module: "broca".into(),
                harness: "broca".into(),
                native_session: "ses_old".into(),
                project_root: "/project".into(),
                model: serde_json::json!({"provider":"anthropic","model":"claude"}),
                plan: serde_json::json!({"identity":"plan-a"}),
                plan_identity: "plan-a".into(),
                host_started_at_ms: None,
                adopted_at_ms: None,
            },
            1,
        )
        .unwrap();
    let kv = Arc::new(MemoryKv::default());
    let mut worker = Worker::new(store.clone());
    worker.kv = Some(kv.clone());
    let entry = SessionLivenessEntry {
        session_id: "ses_old".into(),
        harness: "broca".into(),
        project_id_hint: None,
        canonical_root: "/project".into(),
        state: SessionLivenessState::Idle,
        last_activity_ms: 10,
    };
    let session_key = key(&entry).unwrap();
    worker.observe(entry.clone()).await.unwrap();
    store
        .register_inbox_test_head("agent_archived", "broca", "ses_archived")
        .unwrap();
    let archived_entry = SessionLivenessEntry {
        session_id: "ses_archived".into(),
        ..entry.clone()
    };
    let archived_key = key(&archived_entry).unwrap();
    worker.observe(archived_entry).await.unwrap();
    let other_harness = SessionLivenessEntry {
        harness: "opencode".into(),
        // Use the held-away agent's current session with a different harness.
        session_id: "ses_current".into(),
        ..entry
    };
    let other_key = key(&other_harness).unwrap();
    worker.observe(other_harness).await.unwrap();
    let mut claim = EntorhinalResidence {
        agent_id: "agent_head".into(),
        status: "held_elsewhere".into(),
        holder: Some("other".into()),
        holder_box: None,
        holder_name: None,
        epoch: 1,
        observed_at_ms: 11,
    };
    store.record_entorhinal_residence(&claim).unwrap();
    store
        .record_entorhinal_residence(&EntorhinalResidence {
            agent_id: "agent_archived".into(),
            status: "archived".into(),
            holder: None,
            ..claim.clone()
        })
        .unwrap();
    worker.refresh_projects(false).await.unwrap();
    {
        let values = kv.0.lock().unwrap();
        assert!(!values.contains_key(&session_key));
        assert!(!values.contains_key(&archived_key));
        assert!(values.contains_key(&other_key));
    }
    claim.status = "held_here".into();
    claim.epoch = 2;
    store.record_entorhinal_residence(&claim).unwrap();
    worker.refresh_projects(false).await.unwrap();
    let values = kv.0.lock().unwrap();
    assert!(values.contains_key(&session_key));
    assert!(!values.contains_key(&archived_key));
    assert!(values.contains_key(&other_key));
}

#[tokio::test]
async fn remote_claim_keeps_handover_active_until_it_is_terminal() {
    use prefrontal_core_store::agent_registry::NewResidenceFlip;

    let root = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let store = Arc::new(
        prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
            "residence-liveness-flip",
            root.path().join("store.db").to_string_lossy(),
        ))
        .unwrap(),
    );
    store
        .register_inbox_test_head("agent_head", "opencode", "source")
        .unwrap();
    let source = store
        .get_agent_row("agent_head")
        .unwrap()
        .unwrap()
        .residence
        .unwrap();
    let mut destination = source.clone();
    destination.address_json =
        serde_json::json!({"server":"fixture","session":"destination","version":1}).to_string();
    let kv = Arc::new(MemoryKv::default());
    let mut worker = Worker::new(store.clone());
    worker.kv = Some(kv.clone());
    let entry = SessionLivenessEntry {
        session_id: "source".into(),
        harness: "opencode".into(),
        project_id_hint: None,
        canonical_root: "/project".into(),
        state: SessionLivenessState::Idle,
        last_activity_ms: 10,
    };
    let session_key = key(&entry).unwrap();
    worker.observe(entry.clone()).await.unwrap();
    store
        .begin_residence_flip(&NewResidenceFlip {
            agent_id: "agent_head".into(),
            flip_id: "move".into(),
            canonical_input_hash: "b".repeat(64),
            expected_residence_epoch: source.epoch,
            expected_machine_id: Some(source.machine_id),
            expected_harness: Some(source.harness),
            destination,
            mode: "graceful".into(),
            started_at_ms: 11,
        })
        .unwrap();
    store
        .record_entorhinal_residence(&EntorhinalResidence {
            agent_id: "agent_head".into(),
            status: "held_elsewhere".into(),
            holder: Some("other".into()),
            holder_box: None,
            holder_name: None,
            epoch: 1,
            observed_at_ms: 12,
        })
        .unwrap();
    worker.refresh_projects(false).await.unwrap();
    {
        let values = kv.0.lock().unwrap();
        let published: serde_json::Value = serde_json::from_slice(&values[&session_key]).unwrap();
        assert_eq!(published["state"], "active");
    }
    worker.reconcile().await.unwrap();
    worker.put_marker().await.unwrap();
    let marker: serde_json::Value =
        serde_json::from_slice(&kv.0.lock().unwrap()[RECONCILED_KEY]).unwrap();
    assert_eq!(marker["sessions"], 1);

    store
        .terminalize_prepared_residence_flip(
            "agent_head",
            "move",
            "failed",
            "failed",
            None,
            None,
            13,
        )
        .unwrap();
    worker.refresh_projects(false).await.unwrap();
    assert!(!kv.0.lock().unwrap().contains_key(&session_key));
}

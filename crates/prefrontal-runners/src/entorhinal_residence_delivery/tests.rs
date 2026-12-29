use super::*;
use crate::agent_registry_ops::{
    dispatch_with_residence, DisabledWorkspaceAuthority, RegistryCaller, ReplicaAuthorityAgreement,
    ResidenceEnvironment, OP_DELIVER,
};
use crate::residence::{QuarantineRecord, ResidenceDriver, ResidenceError};
use prefrontal_core_store::agent_registry::{AgentResidence, ResidenceHarness};
use std::sync::Arc;

struct NoLocalContact;

impl ResidenceEnvironment for NoLocalContact {
    fn validate_contact(&self, _: &AgentResidence) -> Result<(), ResidenceError> {
        panic!("a remotely held agent should not be contacted locally")
    }

    fn driver(&self, _: ResidenceHarness) -> Arc<dyn ResidenceDriver> {
        panic!("queued delivery should not invoke a driver")
    }

    fn publish_quarantine(
        &self,
        _: &str,
        _: &str,
        _: i64,
        _: &[u8],
    ) -> Result<QuarantineRecord, ResidenceError> {
        panic!("queued delivery should not publish quarantine data")
    }
}

#[test]
fn entorhinal_waiting_notice_is_rendered_without_changing_queued_disposition() {
    let root = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let store =
        prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
            "residence-reply",
            root.path().join("store.db").to_string_lossy(),
        ))
        .unwrap();
    store
        .register_inbox_test_head("agent_head", "opencode", "session")
        .unwrap();
    store
        .register_inbox_test_head("agent_sender", "opencode", "sender-session")
        .unwrap();
    rusqlite::Connection::open(root.path().join("store.db"))
        .unwrap()
        .execute(
            "UPDATE agent SET name='Sender' WHERE agent_id='agent_sender'",
            [],
        )
        .unwrap();
    store.insert_activation_marker_for_test(1).unwrap();
    store
        .record_entorhinal_residence(
            &prefrontal_core_store::entorhinal_residence::EntorhinalResidence {
                agent_id: "agent_head".into(),
                status: "held_elsewhere".into(),
                holder: Some("other".into()),
                holder_box: None,
                holder_name: None,
                epoch: 1,
                observed_at_ms: 1,
            },
        )
        .unwrap();
    let queued = serde_json::json!({"outcome":"queued","pmid":"pm_test"});
    let annotated = reply(&store, "agent_head", queued.clone());
    assert_eq!(annotated["outcome"], "queued");
    assert_eq!(annotated["waiting_notice"], WAITING);
    assert!(render("queued pmid=pm_test".into(), &annotated).ends_with(WAITING));
    assert_eq!(reply(&store, "unknown", queued.clone()), queued);
    let request = serde_json::json!({"agent_id":"agent_head","delivery_id":"pm_remote","body":{"kind":"peer_message","from_agent":"Sender","content":"wait safely"},"urgency":"normal"});
    let caller = RegistryCaller::ScopedAgent("agent_sender".into());
    let deliver = |request| {
        dispatch_with_residence(
            OP_DELIVER,
            request,
            &store,
            &DisabledWorkspaceAuthority,
            &ReplicaAuthorityAgreement,
            &NoLocalContact,
            &caller,
        )
        .unwrap()
    };
    let accepted = deliver(request.clone());
    assert_eq!(accepted["disposition"], "queued");
    assert_eq!(accepted["waiting_notice"], WAITING);
    assert_eq!(deliver(request), accepted);
    assert_eq!(
        crate::agent_registry_ops::queue_peer_delivery_with_attestation(
            &store,
            "agent_head",
            "pm_peer_remote",
            None,
            None,
            false,
            "Sender",
            Some("agent_sender"),
            None,
            "peer waits too",
            "normal",
            None,
            &[]
        )
        .unwrap(),
        "queued"
    );
}

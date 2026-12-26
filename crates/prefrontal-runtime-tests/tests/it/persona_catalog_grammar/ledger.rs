use prefrontal_core_module::persona::wire::{
    advertised_operations, handles, FlushRequest, RollbackRequest, OP_FLUSH, OP_ROLLBACK,
};
use serde_json::json;
use subc_protocol::manifest::ManagementOperationKind;

#[test]
fn flush_and_rollback_are_closed_mutation_operations() {
    let operations = advertised_operations();
    for name in [OP_FLUSH, OP_ROLLBACK] {
        assert!(handles(name), "{name} must be accepted by handles()");
        assert_eq!(
            operations
                .iter()
                .find(|operation| operation.name == name)
                .expect("operation must be advertised")
                .kind,
            ManagementOperationKind::Mutate
        );
    }

    let flush = FlushRequest::parse(&json!({
        "selector": "agent:agent-1",
        "expected_active": [{
            "target": "agent:agent-1",
            "source_revision_hash": null,
        }],
        "reason": "publish reviewed catalog",
    }))
    .unwrap();
    assert_eq!(flush.expected_active.unwrap()[0].source_revision_hash, None);
    assert!(FlushRequest::parse(&json!({
        "selector": "agent:agent-1",
        "reason": "publish",
        "cache_bust": true,
    }))
    .is_err());

    let rollback = RollbackRequest::parse(&json!({
        "targets": ["role:mason"],
        "revision": { "source_revision_hash": "a".repeat(64) },
        "expected_active": [{
            "target": "role:mason",
            "source_revision_hash": "b".repeat(64),
        }],
        "reason": "restore the previous reviewed prompt",
    }))
    .unwrap();
    assert_eq!(rollback.targets, ["role:mason"]);
    assert!(RollbackRequest::parse(&json!({
        "targets": ["role:mason"],
        "revision": {
            "source_revision_hash": "a".repeat(64),
            "activation_id": "pact-1",
        },
        "expected_active": [],
        "reason": "ambiguous",
    }))
    .is_err());
}

use prefrontal_core_module::persona::wire::{FlushRequest, RollbackRequest};
use serde_json::json;

#[test]
fn flush_and_rollback_reject_unknown_request_fields() {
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

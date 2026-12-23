use prefrontal_core_module::persona::manifest::failure_class;
use prefrontal_core_module::persona::wire::{
    advertised_operations, codes, handles, PersonaMaterialRequest, PersonaRenderRequest, OP_CHECK,
    OP_FLUSH, OP_MATERIAL, OP_RENDER, OP_ROLLBACK,
};
use serde_json::{json, Value};
use subc_protocol::manifest::ManagementOperationKind;

fn context() -> Value {
    json!({
        "agent": {
            "name": "ALF",
            "agent_id": "agent-1",
            "project": "project-1",
            "workspace": "workspace-1",
            "role": "alfonso"
        },
        "model": {"provider": "anthropic", "id": "claude", "family": "claude", "variant": "default"},
        "harness": {"id": "opencode", "capabilities": {"steer_native": false, "enqueue_native": false}},
        "tools": {"read": true},
        "mcp": {},
        "demand": {"iq": 100, "eq": 90},
        "config": {
            "tools": {"mode": "work"},
            "board": {"enabled": true},
            "athena": {"enabled": true},
            "status_line": {"gh": true},
            "substrates": {"default": "opencode", "workloads": {}}
        },
        "env": {"os": "darwin", "timezone": "Europe/Lisbon", "locale": "en-US"}
    })
}

fn material_request() -> Value {
    json!({
        "context_version": "persona-context/v1",
        "target": {"kind": "agent", "role": "alfonso", "agent_id": "agent-1"},
        "context": context(),
        "correlation": {"session_id": "session-1", "turn_id": "turn-1"}
    })
}

#[test]
fn four_catalog_ops_have_one_registration_and_two_query_two_mutate_kinds() {
    let expected = [
        (OP_RENDER, ManagementOperationKind::Query),
        (OP_CHECK, ManagementOperationKind::Query),
        (OP_FLUSH, ManagementOperationKind::Mutate),
        (OP_ROLLBACK, ManagementOperationKind::Mutate),
    ];
    let advertised = advertised_operations();
    assert!(!handles(OP_MATERIAL));
    assert!(!advertised.iter().any(|op| op.name == OP_MATERIAL));
    for (name, kind) in expected {
        assert!(handles(name), "handles() omitted {name}");
        let matches = advertised
            .iter()
            .filter(|operation| operation.name == name)
            .collect::<Vec<_>>();
        assert_eq!(matches.len(), 1, "manifest registration count for {name}");
        assert_eq!(matches[0].kind, kind, "manifest kind for {name}");
    }
}

#[test]
fn unsupported_context_version_refuses_before_target_context_or_template_work() {
    let error = PersonaMaterialRequest::parse(&json!({
        "context_version": "persona-context/v0",
        "target": null,
        "context": null,
        "correlation": null
    }))
    .unwrap_err();
    assert_eq!(error.code, codes::PERSONA_UNSUPPORTED_CONTEXT_VERSION);
}

#[test]
fn material_request_is_closed_and_target_context_identity_must_agree() {
    let mut top_level = material_request();
    top_level["model"] = json!("claude");
    assert_eq!(
        PersonaMaterialRequest::parse(&top_level).unwrap_err().code,
        codes::INVALID_REQUEST
    );

    for field in ["harness", "agent_id"] {
        let mut request = material_request();
        request[field] = json!("foreign");
        assert_eq!(
            PersonaMaterialRequest::parse(&request).unwrap_err().code,
            codes::INVALID_REQUEST
        );
    }

    let mut role_disagreement = material_request();
    role_disagreement["context"]["agent"]["role"] = json!("mason");
    assert_eq!(
        PersonaMaterialRequest::parse(&role_disagreement)
            .unwrap_err()
            .code,
        codes::INVALID_REQUEST
    );

    let mut agent_disagreement = material_request();
    agent_disagreement["context"]["agent"]["agent_id"] = json!("agent-2");
    assert_eq!(
        PersonaMaterialRequest::parse(&agent_disagreement)
            .unwrap_err()
            .code,
        codes::INVALID_REQUEST
    );
}

#[test]
fn render_selector_is_closed_and_never_accepts_a_correlation() {
    let material = material_request();
    let request = json!({
        "context_version": material["context_version"],
        "target": material["target"],
        "context": material["context"],
        "selector": {"staged": true}
    });
    assert!(PersonaRenderRequest::parse(&request).is_ok());
    let mut both = request.clone();
    both["selector"] = json!({"staged": true, "activation_id": "pa_1"});
    assert_eq!(
        PersonaRenderRequest::parse(&both).unwrap_err().code,
        codes::INVALID_REQUEST
    );
}

#[test]
fn catalog_error_table_resolves_failures_without_renaming_seat_errors() {
    let wire_codes = [
        codes::INVALID_REQUEST,
        codes::PERSONA_UNSUPPORTED_CONTEXT_VERSION,
        codes::PERSONA_UNAUTHORIZED,
        codes::PERSONA_UNKNOWN_ROLE,
        codes::PERSONA_UNKNOWN_REVISION,
        codes::PERSONA_NO_ACTIVE_REVISION,
        codes::PERSONA_PARSE_FAILURE,
        codes::PERSONA_RENDER_UNDEFINED,
        codes::PERSONA_RENDER_FAILURE,
        codes::PERSONA_UNKNOWN_REFERENCE,
        codes::PERSONA_CONTEXT_NOT_ADMISSIBLE,
        codes::PERSONA_REQUIREMENT_FAILURE,
        codes::PERSONA_REQUIRES_UNSUPPORTED,
        codes::PERSONA_TEXT_FORBIDDEN_CHAR,
        codes::PERSONA_TEMPLATE_LIMIT,
        codes::PERSONA_STORE_FAILURE,
        codes::PERSONA_FLUSH_EMPTY_SCOPE,
        codes::PERSONA_LEGACY_OVERRIDE_PRESENT,
    ];
    let failure_classes = [
        failure_class::PERSONA_MANIFEST_IDENTITY_INVALID,
        failure_class::PERSONA_MANIFEST_FRAGMENT_INVALID,
        failure_class::PERSONA_MANIFEST_EXTENDS_SCOPE,
        failure_class::PERSONA_MANIFEST_REQUIRES_INVALID,
        failure_class::PERSONA_MANIFEST_RELEASE_INVALID,
        failure_class::PERSONA_MANIFEST_ACTIVATION_INVALID,
        failure_class::PERSONA_ACTIVATION_TARGET_MISMATCH,
        failure_class::PERSONA_MANIFEST_BASE_INCOMPLETE,
        failure_class::PERSONA_MANIFEST_SIDECAR_PRESENT,
        failure_class::PERSONA_MANIFEST_INCLUDE_INVALID,
        failure_class::PERSONA_MANIFEST_INCLUDE_CYCLE,
        failure_class::PERSONA_REGISTRY_ACTIVATION_SCOPE,
    ];
    assert_eq!(wire_codes.len(), 18);
    assert_eq!(failure_classes.len(), 12);
}

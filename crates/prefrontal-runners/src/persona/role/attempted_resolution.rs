//! Attempted resolution records for fail-closed role dispatches.
//!
//! Three fail-closed cases produce an `AttemptedResolution` record with `failure_stage`:
//! 1. `transport_unavailable`
//! 2. `context_parse`
//! 3. `base_render`
//!
//! A source render failure degrades and writes NO attempted record.
//! `rendered_digest` is null in all three fail-closed cases.

use serde_json::json;
#[cfg(any(test, feature = "test-support"))]
use serde_json::Value;

pub use crate::persona::ledger::{
    AttemptedResolution, FailureStage, LegIdentity, ATTEMPTED_RESOLUTION_FIELD_NAMES,
};
use crate::persona::wire::{codes, PersonaKind, WireError};

/// Create an attempted resolution record for unavailable core transport.
pub fn record_transport_unavailable(role_id: &str, resolution_scope: &str) -> AttemptedResolution {
    AttemptedResolution {
        role_id: role_id.to_string(),
        persona_kind: PersonaKind::Role,
        resolution_scope: resolution_scope.to_string(),
        failure_stage: FailureStage::TransportUnavailable,
        source_revision_hash: None,
        top_tier: None,
        context_hash: None,
        contract_hash: None,
        rendered_digest: None,
    }
}

/// Create an attempted resolution record when host facts are missing and context parse fails.
pub fn record_context_parse(
    role_id: &str,
    resolution_scope: &str,
    source_revision_hash: Option<String>,
    top_tier: Option<String>,
    contract_hash: Option<String>,
) -> AttemptedResolution {
    AttemptedResolution {
        role_id: role_id.to_string(),
        persona_kind: PersonaKind::Role,
        resolution_scope: resolution_scope.to_string(),
        failure_stage: FailureStage::ContextParse,
        source_revision_hash,
        top_tier,
        context_hash: None,
        contract_hash,
        rendered_digest: None,
    }
}

/// Create an attempted resolution record when the embedded base itself fails to render.
pub fn record_base_render(
    role_id: &str,
    resolution_scope: &str,
    source_revision_hash: Option<String>,
    context_hash: Option<String>,
    contract_hash: Option<String>,
) -> AttemptedResolution {
    AttemptedResolution {
        role_id: role_id.to_string(),
        persona_kind: PersonaKind::Role,
        resolution_scope: resolution_scope.to_string(),
        failure_stage: FailureStage::BaseRender,
        source_revision_hash,
        top_tier: Some("base".to_string()),
        context_hash,
        contract_hash,
        rendered_digest: None,
    }
}

/// Convert an attempted resolution record into a typed `persona_role_unresolved` WireError.
pub fn to_persona_role_unresolved_error(record: &AttemptedResolution) -> WireError {
    WireError::new(
        codes::PERSONA_ROLE_UNRESOLVED,
        format!(
            "role resolution failed closed for `{}` at stage `{}`",
            record.role_id,
            record.failure_stage.as_str()
        ),
    )
    .with_details(json!({
        "resolution_scope": record.resolution_scope,
        "attempted_resolution": record,
    }))
}

/// Companion assertion: verify that no leg identity row carries a null in any of
/// the five tuple fields (`source_revision_hash`, `top_tier`, `context_hash`,
/// `contract_hash`, `rendered_digest`).
#[cfg(any(test, feature = "test-support"))]
pub fn assert_no_null_in_leg_identity(identity: &LegIdentity) {
    let value = serde_json::to_value(identity).expect("serialize LegIdentity");
    let obj = value.as_object().expect("LegIdentity must be JSON object");
    for field in &[
        "source_revision_hash",
        "top_tier",
        "context_hash",
        "contract_hash",
        "rendered_digest",
    ] {
        let field_val = obj.get(*field).unwrap_or(&Value::Null);
        assert!(
            !field_val.is_null(),
            "leg identity field `{field}` cannot be null"
        );
        let s = field_val
            .as_str()
            .unwrap_or_else(|| panic!("leg identity field `{field}` must be a string"));
        if *field != "contract_hash" {
            assert!(
                !s.is_empty(),
                "leg identity field `{field}` cannot be empty"
            );
        }
    }
}

/// Companion assertion: verify that an AttemptedResolution record matches the spec contract:
/// - Exactly nine field names.
/// - `failure_stage` is exactly one of the three producing stages.
/// - `rendered_digest` is strictly null.
/// - Every identity field is either a real produced value or explicit null (not empty string).
#[cfg(any(test, feature = "test-support"))]
pub fn assert_valid_attempted_resolution(record: &AttemptedResolution) {
    let value = serde_json::to_value(record).expect("serialize AttemptedResolution");
    let obj = value
        .as_object()
        .expect("AttemptedResolution must be JSON object");

    assert_eq!(
        obj.len(),
        9,
        "AttemptedResolution must have exactly 9 fields"
    );
    for field in ATTEMPTED_RESOLUTION_FIELD_NAMES {
        assert!(
            obj.contains_key(field),
            "AttemptedResolution missing field `{field}`"
        );
    }

    assert!(
        obj.get("rendered_digest").map_or(false, |v| v.is_null()),
        "`rendered_digest` must be explicit null in attempted_resolution"
    );

    let stage = record.failure_stage.as_str();
    assert!(
        stage == "transport_unavailable" || stage == "context_parse" || stage == "base_render",
        "failure_stage must be one of the three producing values, got `{stage}`"
    );

    // Mutation defense: prove no absent field is represented as empty string
    for field in &[
        "source_revision_hash",
        "top_tier",
        "context_hash",
        "contract_hash",
        "rendered_digest",
    ] {
        if let Some(val) = obj.get(*field) {
            if let Some(s) = val.as_str() {
                assert!(
                    !s.is_empty(),
                    "field `{field}` in attempted_resolution cannot be an empty string; must be explicit null when absent"
                );
            }
        }
    }
}

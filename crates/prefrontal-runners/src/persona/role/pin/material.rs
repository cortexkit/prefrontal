//! Pinned role material representation.
//!
//! A pin holds the served bytes (or an eviction-proof immutable reference)
//! beside the 5-element identity tuple:
//! (source_revision_hash, top_tier, context_hash, contract_hash, rendered_digest).

use prefrontal_core::campaign::CampaignRolePinRecord;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::persona::role::inventory;
use crate::persona::role::RoleMaterial;
use crate::persona::wire::PersonaKind;

/// Pinned role material holding the served bytes beside the complete identity tuple.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PinnedRoleMaterial {
    pub role_id: String,
    pub persona_kind: PersonaKind,
    pub source_revision_hash: String,
    pub top_tier: String,
    pub context_hash: String,
    pub contract_hash: String,
    pub rendered_digest: String,
    pub bytes_utf8: String,
    pub pinned_at: i64,
    #[serde(default)]
    pub source_capture_json: Option<String>,
}
prefrontal_core::held_bytes!(serialized: PinnedRoleMaterial);

impl PinnedRoleMaterial {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        role_id: impl Into<String>,
        source_revision_hash: impl Into<String>,
        top_tier: impl Into<String>,
        context_hash: impl Into<String>,
        contract_hash: impl Into<String>,
        rendered_digest: impl Into<String>,
        bytes_utf8: impl Into<String>,
        pinned_at: i64,
    ) -> Self {
        Self {
            role_id: role_id.into(),
            persona_kind: PersonaKind::Role,
            source_revision_hash: source_revision_hash.into(),
            top_tier: top_tier.into(),
            context_hash: context_hash.into(),
            contract_hash: contract_hash.into(),
            rendered_digest: rendered_digest.into(),
            bytes_utf8: bytes_utf8.into(),
            pinned_at,
            source_capture_json: None,
        }
    }

    /// Old disk layers remain decodable so the resume caller can reselect the role.
    pub fn has_disk_capture(&self) -> bool {
        self.source_capture_json
            .as_deref()
            .and_then(|raw| crate::persona::role::good::ComposedSourceSnapshot::from_json(raw).ok())
            .is_some_and(|snapshot| snapshot.has_disk_layer())
    }

    /// Check current admission using only the immutable source retained by the pin.
    /// Missing facts never authorize a restricted source; missing source never implies any/any.
    pub fn require_admissible(
        &self,
        context: Option<&crate::persona::context::PersonaContext>,
        tool_catalog: Option<&crate::persona::manifest::ToolCatalog>,
    ) -> Result<(), crate::persona::wire::WireError> {
        use crate::persona::wire::{codes, WireError};
        let unavailable = |reason: String| {
            WireError::new(codes::PERSONA_ROLE_PIN_CONTEXT_REQUIRED, reason).with_details(json!({
                "role": self.role_id, "source_revision_hash": self.source_revision_hash,
            }))
        };
        let raw = self
            .source_capture_json
            .as_deref()
            .ok_or_else(|| unavailable("role pin has no retained activation source".into()))?;
        let snapshot = crate::persona::role::good::ComposedSourceSnapshot::from_json(raw)
            .map_err(|error| unavailable(error.to_string()))?;
        if snapshot.role != self.role_id {
            return Err(unavailable(
                "retained activation source names a different role".into(),
            ));
        }
        let loaded =
            crate::persona::role::compose_role(snapshot.to_captured_source_set(), tool_catalog)
                .map_err(|error| unavailable(error.message))?;
        let activation = &loaded.manifest.activation.contexts;
        let details = json!({
            "role": self.role_id, "source_revision_hash": self.source_revision_hash,
            "pinned_activation": activation,
            "current_facts": context.map(|ctx| json!({"model_family": ctx.model.family, "harness": ctx.harness.id})),
        });
        match context {
            Some(context) => crate::persona::ops::require_role_admissible(&loaded, context)
                .map_err(|_| {
                    WireError::new(
                        codes::PERSONA_ROLE_PIN_INACTIVE,
                        "pinned role source does not admit the current request",
                    )
                    .with_details(details)
                }),
            None if activation
                .iter()
                .any(|pair| pair.model_family == "any" && pair.harness == "any") =>
            {
                Ok(())
            }
            None => Err(WireError::new(
                codes::PERSONA_ROLE_PIN_CONTEXT_REQUIRED,
                "restricted role pin requires current model and harness facts",
            )
            .with_details(details)),
        }
    }

    /// Recover the typed provider prefix from material minted by the role resolver.
    pub fn to_role_material(&self) -> Option<RoleMaterial> {
        inventory::find(&self.role_id).map(|row| {
            RoleMaterial::from_inventory_row(
                row,
                &self.source_revision_hash,
                &self.context_hash,
                &self.contract_hash,
                &self.rendered_digest,
                &self.bytes_utf8,
            )
        })
    }

    /// Convert to campaign store record.
    pub fn as_campaign_record(&self, campaign_id: &str) -> CampaignRolePinRecord {
        CampaignRolePinRecord {
            campaign_id: campaign_id.to_string(),
            role_id: self.role_id.clone(),
            persona_kind: "role".to_string(),
            source_revision_hash: self.source_revision_hash.clone(),
            top_tier: self.top_tier.clone(),
            context_hash: self.context_hash.clone(),
            contract_hash: self.contract_hash.clone(),
            rendered_digest: self.rendered_digest.clone(),
            bytes_utf8: self.bytes_utf8.clone(),
            pinned_at: self.pinned_at,
            context_version: None,
            context_json: None,
            source_capture_json: self.source_capture_json.clone(),
        }
    }

    /// Construct response matching persona.material wire shape.
    pub fn wire_response(&self, served_at: i64) -> Value {
        json!({
            "target": format!("role:{}", self.role_id),
            "source_revision_hash": self.source_revision_hash,
            "top_tier": self.top_tier,
            "context_hash": self.context_hash,
            "contract_hash": self.contract_hash,
            "material_hash": crate::persona::role::cache_identity::role_material_hash(&self.source_revision_hash, &self.context_hash, &self.contract_hash, &self.bytes_utf8),
            "bytes_utf8": self.bytes_utf8,
            "served_at": served_at,
        })
    }
}

impl From<CampaignRolePinRecord> for PinnedRoleMaterial {
    fn from(r: CampaignRolePinRecord) -> Self {
        Self {
            role_id: r.role_id,
            persona_kind: PersonaKind::Role,
            source_revision_hash: r.source_revision_hash,
            top_tier: r.top_tier,
            context_hash: r.context_hash,
            contract_hash: r.contract_hash,
            rendered_digest: r.rendered_digest,
            bytes_utf8: r.bytes_utf8,
            pinned_at: r.pinned_at,
            source_capture_json: r.source_capture_json,
        }
    }
}

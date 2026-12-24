//! Typed fixed-prefix material for provider role sends.

use serde_json::{json, Value};

use super::inventory::RoleInventoryRow;

/// Fixed instruction bytes resolved by the role path of `persona.material`.
///
/// Fields and construction stay private so provider callers cannot turn an
/// arbitrary string into fixed-prefix material. Dynamic per-leg text has its own
/// type in `provider::role_send` and never enters this value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoleMaterial {
    inventory_id: &'static str,
    source_revision_hash: String,
    context_hash: String,
    contract_hash: String,
    material_hash: String,
    bytes_utf8: String,
}

impl RoleMaterial {
    pub(super) fn from_inventory_row(
        row: &'static RoleInventoryRow,
        source_revision_hash: &str,
        context_hash: &str,
        contract_hash: &str,
        material_hash: &str,
        bytes_utf8: &str,
    ) -> Self {
        Self {
            inventory_id: row.role_id,
            source_revision_hash: source_revision_hash.to_string(),
            context_hash: context_hash.to_string(),
            contract_hash: contract_hash.to_string(),
            material_hash: material_hash.to_string(),
            bytes_utf8: bytes_utf8.to_string(),
        }
    }

    pub fn inventory_id(&self) -> &'static str {
        self.inventory_id
    }

    pub fn fixed_prefix(&self) -> &str {
        &self.bytes_utf8
    }

    pub fn source_revision_hash(&self) -> &str {
        &self.source_revision_hash
    }

    pub fn context_hash(&self) -> &str {
        &self.context_hash
    }

    pub fn contract_hash(&self) -> &str {
        &self.contract_hash
    }

    pub fn material_hash(&self) -> &str {
        &self.material_hash
    }

    pub(in crate::persona) fn wire_response(&self, served_at: i64) -> Value {
        // The wire target is the request target (`role:<id>`), the same spelling the
        // non-inventory fallback and pinned material serve; a role entering the
        // inventory must not change what its callers see.
        json!({
            "target": format!("role:{}", self.inventory_id),
            "source_revision_hash": self.source_revision_hash,
            "context_hash": self.context_hash,
            "contract_hash": self.contract_hash,
            "material_hash": self.material_hash,
            "bytes_utf8": self.bytes_utf8,
            "served_at": served_at,
        })
    }
}

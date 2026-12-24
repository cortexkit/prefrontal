//! Cache identity and material identity derivation for catalog roles.
//!
//! Enforces:
//! - Contract hash participates in material identity.
//! - Contract hash participates in the render cache key.
//! - Aggregator and gather campaign cache keys are derived from their contract hashes,
//!   retiring `GATHER_CONTEXT_CACHE_KEY_V2` and manual version bumps.

use prefrontal_core::rfc8785::sha256_hex_utf8;
use serde::Serialize;
use serde_json::json;

use super::contract::contract_hash;

/// Composite render cache key containing source revision hash, context hash, and contract hash.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
pub struct RenderCacheKey {
    pub source_revision_hash: String,
    pub context_hash: String,
    pub contract_hash: String,
}

impl RenderCacheKey {
    pub fn new(
        source_revision_hash: impl Into<String>,
        context_hash: impl Into<String>,
        contract_hash: impl Into<String>,
    ) -> Self {
        Self {
            source_revision_hash: source_revision_hash.into(),
            context_hash: context_hash.into(),
            contract_hash: contract_hash.into(),
        }
    }
}

/// Compute the material hash for a role resolution, incorporating `contract_hash`.
pub fn role_material_hash(
    source_revision_hash: &str,
    context_hash: &str,
    contract_hash: &str,
    bytes_utf8: &str,
) -> String {
    let canonical = prefrontal_core::rfc8785::canonical_json(&json!({
        "schema": "persona-material/v2",
        "source_revision_hash": source_revision_hash,
        "context_hash": context_hash,
        "contract_hash": contract_hash,
        "bytes_utf8": bytes_utf8,
    }))
    .expect("role material payload serialization is infallible");
    sha256_hex_utf8(&canonical)
}

/// Derive the gather campaign cache key from its contract hash.
pub fn gather_campaign_cache_key(contract_hash: &str) -> String {
    format!("alfonso-gather-{contract_hash}")
}

/// Derive the current gather campaign cache key from the live derived `spec.gather` contract.
pub fn current_gather_campaign_cache_key() -> String {
    gather_campaign_cache_key(&contract_hash("spec.gather"))
}

/// Derive the aggregator campaign cache key from its contract hash.
pub fn aggregator_campaign_cache_key(contract_hash: &str) -> String {
    format!("alfonso-spec-aggregator-{contract_hash}")
}

/// Derive the current aggregator campaign cache key from the live derived `spec.aggregator` contract.
pub fn current_aggregator_campaign_cache_key() -> String {
    aggregator_campaign_cache_key(&contract_hash("spec.aggregator"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cache_keys_incorporate_contract_hash() {
        let key1 = gather_campaign_cache_key("hash_a");
        let key2 = gather_campaign_cache_key("hash_b");
        assert_ne!(key1, key2);
        assert!(key1.contains("hash_a"));

        let agg1 = aggregator_campaign_cache_key("hash_a");
        let agg2 = aggregator_campaign_cache_key("hash_b");
        assert_ne!(agg1, agg2);
        assert!(agg1.contains("hash_a"));
    }

    #[test]
    fn render_cache_key_differentiates_on_contract_hash() {
        let key1 = RenderCacheKey::new("src", "ctx", "contract_1");
        let key2 = RenderCacheKey::new("src", "ctx", "contract_2");
        assert_ne!(key1, key2);
    }
}

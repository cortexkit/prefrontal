//! What the caches of Git answers hold, for the report of the process's memory.

use prefrontal_core::held_bytes;
use prefrontal_core::held_memory::{serialized_bytes, Collection, HeldBytes, Meter};

use super::{
    delivery_diff::ManifestNoise, ChangedLines, CommitKeyedCache, Refusal, SettlementReceiptIndex,
    WorktreeDeliveryFacts,
};

held_bytes!(WorktreeDeliveryFacts {
    branch,
    integration_ref
});
held_bytes!(SettlementReceiptIndex { tip, receipts });
held_bytes!(ChangedLines {
    substantive_manifests,
    noise
});
held_bytes!(ManifestNoise { path, description });

impl HeldBytes for Refusal {
    fn held_bytes(&self, meter: &mut Meter) -> usize {
        self.message.held_bytes(meter) + self.detail.as_ref().map_or(0, serialized_bytes)
    }
}

// Written out because a derived one would ask the cached value for a default.
impl<T> Default for CommitKeyedCache<T> {
    fn default() -> Self {
        Self {
            entries: Default::default(),
            bytes: 0,
        }
    }
}

impl<T: HeldBytes> HeldBytes for CommitKeyedCache<T> {
    fn held_bytes(&self, meter: &mut Meter) -> usize {
        self.entries.held_bytes(meter)
    }
}

impl<T: HeldBytes> Collection for CommitKeyedCache<T> {
    fn entries(&self) -> usize {
        self.entries.len()
    }
}

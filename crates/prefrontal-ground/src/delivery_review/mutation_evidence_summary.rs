use super::{claim_field, evidence_entry_reddened, MutationPaths};
use serde_json::Value;

#[derive(Clone, Copy, Default)]
pub struct MutationEvidenceSummary {
    pub controls: usize,
    pub reddened: usize,
    pub unverified: usize,
}

impl MutationEvidenceSummary {
    pub fn without_checkout(entries: &[Value]) -> Self {
        let mut summary = Self::default();
        let mut paths = MutationPaths::new(None, None);
        for entry in entries {
            summary.record(entry, &mut paths);
        }
        summary
    }

    pub(super) fn record(&mut self, entry: &Value, paths: &mut MutationPaths<'_>) -> bool {
        self.controls += 1;
        let reddened = evidence_entry_reddened(entry, paths);
        if reddened {
            self.reddened += 1;
        } else if claim_field(entry, "outcome", "outcome").eq_ignore_ascii_case("reddened") {
            self.unverified += 1;
        }
        reddened
    }
}

use super::SpecDocument;

// Small fences and acceptance lists keep a slice independently executable and
// reviewable. These defaults require an explicit split instead of allowing one
// slice to cover a whole tree or an unbounded checklist.
const DEFAULT_SLICE_FENCE_UNITS: usize = 4;
pub const MAX_SLICE_ACCEPTANCE_LINES: usize = 12;

pub fn parse_spec_fence_units(raw: &str) -> Result<usize, String> {
    let value = raw.trim();
    value
        .parse::<usize>()
        .ok()
        .filter(|_| value.bytes().all(|byte| byte.is_ascii_digit()))
        .filter(|units| (1..=32).contains(units))
        .ok_or_else(|| format!("fence_units must be an integer from 1 to 32, got {value:?}"))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SpecPlanCaps {
    pub max_slices: usize,
    pub max_tokens_per_slice: usize,
    pub max_acceptance_criteria: usize,
    pub max_fence_entries: usize,
    pub max_fence_units: usize,
}

impl Default for SpecPlanCaps {
    fn default() -> Self {
        Self {
            max_slices: 32,
            max_tokens_per_slice: 4_096,
            max_acceptance_criteria: 32,
            max_fence_entries: 128,
            max_fence_units: DEFAULT_SLICE_FENCE_UNITS,
        }
    }
}

impl SpecDocument {
    pub fn plan_caps(&self) -> SpecPlanCaps {
        SpecPlanCaps {
            max_fence_units: self.fence_units.unwrap_or(DEFAULT_SLICE_FENCE_UNITS),
            ..SpecPlanCaps::default()
        }
    }
}

//! Per-role waiver entries. Files are isolated so one role can remove its
//! waiver without editing another role's evidence.

pub mod athena_panel_member;
pub mod athena_synthesizer;
pub mod mason;
pub mod spec_aggregator;
pub mod spec_gather;
pub mod wake_author;

use super::RoleWaiverEntry;

/// Enumerate all registered per-role entries.
pub fn all_entries() -> Vec<RoleWaiverEntry> {
    vec![
        spec_gather::entry(),
        spec_aggregator::entry(),
        athena_panel_member::entry(),
        athena_synthesizer::entry(),
        wake_author::entry(),
        mason::entry(),
    ]
}

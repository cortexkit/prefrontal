use super::{rows, RoleInventoryRow};

/// Add a role only when its embedded base and byte-for-byte identity fixture
/// are also present, so every listed role has a verified embedded prompt.
pub(super) static ROWS: &[RoleInventoryRow] = &[
    rows::athena_panel_member::ROW,
    rows::athena_synthesizer::ROW,
    rows::sidekick_explore::EXPLORE_ROW,
    rows::sidekick_gather::ROW,
    rows::sidekick_reader_reviewer::READER_ROW,
    rows::sidekick_reader_reviewer::REVIEWER_ROW,
    rows::sidekick_map::MAP_ROW,
    rows::wake_author::ROW,
    rows::spec_gather::ROW,
    rows::spec_member::ROW,
    rows::spec_aggregator::ROW,
    rows::mason::ROW,
];

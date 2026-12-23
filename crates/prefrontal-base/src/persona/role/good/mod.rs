//! Good revision history, snapshots, and degraded resolution for catalog roles.
//!
//! Good rows are keyed `(role id, resolution scope, composed source revision hash)`
//! with a newest-good pointer per `(role id, resolution scope)`. Each row holds
//! the composed source revision hash, contributing tier hashes, contract hash,
//! rendered digest, and an immutable composed-source snapshot taken from the one
//! captured source set.
//!
//! Degraded resolution serves the last good revision on parse/render failure,
//! logs once per source hash, is reported by `persona.check`, and makes the next
//! `work(show)` print a one-line header.

pub mod degraded;
pub mod history;
pub mod snapshot;

pub use degraded::{
    clear_degraded_notices, clear_logged_failing_sources, has_logged_failing_source,
    log_degraded_once, peek_degraded_notice, record_degraded_notice, take_degraded_notice,
    DegradedNotice,
};
pub use history::{
    clear_good_history_memory, fetch_good_revisions, record_good_revision_in_memory,
    walk_good_history_and_render, WalkHop, WalkResult,
};
pub use snapshot::{ComposedSourceSnapshot, SnapshotLayer};

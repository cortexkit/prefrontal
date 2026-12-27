//! prefrontal-core: the pure, wire-agnostic core for the Alfonso-specific domains.
//!
//! Mirrors `prefrontal-routing-core`: domain TYPES and store TRAITS live here, the
//! SQLite implementations live in `prefrontal-core-store`, and the subc module
//! (`prefrontal-core-module`) wraps them behind management-surface ops. This crate
//! knows nothing about subc or rusqlite.
//!
//! Domains (added incrementally, each its own migration namespace in one DB):
//!   - `work_graph`: the typed work-item + dependency graph (first mover).
//!   - `peer_messages`: cross-session/cross-harness message store.
//!   - `hires`: the durable-hire registry + evaluations.
//!   - `ask`: the unified escalation primitive (parent-asks + user-asks).
//!   - `effects`: the manager-cutover provider registry + effect-intent log.

pub mod identity;
pub use identity::{is_self, DATA_DIRECTORY, LEGACY_MODULE_ID, MODULE_ID};

pub mod agent_addressing;
pub mod ask;
pub mod attestation;
pub mod campaign;
pub mod causes;
pub mod consult;
mod directory_key;
mod json_error_place;
pub use json_error_place::json_error_place;
pub mod effects;
pub mod evidence;
pub mod failure_detail;
pub mod harness;
pub mod held_memory;
pub mod manager;
pub mod peer_messages;
pub mod rfc8785;
pub mod spending_wait;
pub mod stored_path;
pub use directory_key::directory_key;
pub mod wake_plan;
pub mod wakes;
pub mod work_graph;

pub mod rooms;
pub mod store {
    pub mod role_good_revision;
}
pub mod utc_time;

pub mod write_ledger;

//! Catalog role dispatch-unit pinning and resume.
//!
//! Pin keys are per dispatch unit:
//! - Campaign: campaign id (persisted across restart)
//! - Spawn: session_id from wire correlation (turn_id strictly excluded)
//! - Call: caller-supplied call id (caller-held, never persisted)
//! - Lane: background task id (bg_*), resolved once at launch (caller-held under task id)

pub mod key;
pub mod material;
pub mod resume;
pub mod store;

pub use key::RolePinKey;
pub use material::PinnedRoleMaterial;
pub use resume::{validate_pin_resume, validate_pin_resume_for_role, PinResumeOutcome};
pub use store::{
    clear_good_history, clear_in_memory_pins, get_spawn_context, get_spawn_pin,
    is_revision_in_good_history, record_good_revision, record_spawn_context, record_spawn_pin,
    GoodRevisionRecord, DEFAULT_GOOD_HISTORY_RETENTION_CAP,
};

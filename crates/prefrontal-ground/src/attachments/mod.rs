//! Private ownership boundary for attachment staging and delivery behavior.
//!
//! The component owns per-upload serialization and the complete attachment
//! command, query, and recovery implementation. Callers receive stable values
//! and typed errors, never an attachment lock or a general store capability.

#[allow(unexpected_cfgs)]
#[cfg(compile_fail_probe_attachments)]
mod boundary_probe;
pub mod commands;
mod queries;
pub mod recovery;
mod runtime;
mod seams;
pub mod state;

/// The staged path's effective size ceiling, shared so host-recorded file reads admit
/// exactly the bytes staging would accept instead of a second number that can drift.
pub use commands::{
    advertised_operations, dispatch, handles, AttachmentOpError, ATTACHMENT_CHUNK_BYTES,
};
#[cfg(test)]
pub use queries::read_committed_attachment_at;
#[cfg(any(test, feature = "test-support"))]
pub use queries::ATTACHMENT_SPOOL_DIRECTORY;
pub use queries::{attachment_spool_location, CommittedAttachment};
pub use recovery::{ATTACHMENTS_RECOVERY_DRIVER_COUNT, ATTACHMENTS_RECOVERY_WORK_ITEM_LIMIT};
pub use runtime::{attachments_runtime_items, attachments_runtime_methods};
pub use seams::AttachmentsStore;
pub use state::{shared_attachments, Attachments};

use crate::harness_attach::SessionProjection;
use std::sync::Arc;

#[derive(Clone)]
pub struct PinnedHarnessSession {
    pub projection: Option<Arc<SessionProjection>>,
}

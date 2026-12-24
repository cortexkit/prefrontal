//! Attachment-specific persistence seam.
//!
//! The attachment component names only the rows and transitions it owns. The
//! seam cannot return manager state, a shared context, a mutex, or an unrelated
//! store interface.

use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core_store::{AlfonsoCoreStore, AttachmentUploadRecord, CreateAttachmentUpload};

/// The exact durable operations required by attachment staging, delivery, and
/// spool recovery.
pub trait AttachmentsStore: Send + Sync {
    fn attachment_max_bytes_config(&self) -> Result<Option<String>, String>;
    /// Adopt-or-mint in one transaction. `begin` must use this rather than a
    /// lookup followed by a create: the pair releases the connection between
    /// them, and two concurrent begins for the same digest then mint two spools.
    /// Returns the record and whether it was adopted.
    fn begin_attachment_upload(
        &self,
        input: &CreateAttachmentUpload,
    ) -> Result<(AttachmentUploadRecord, bool), String>;
    fn delete_attachment_upload(&self, attachment_id: &str) -> Result<(), String>;
    fn attachment_upload(
        &self,
        attachment_id: &str,
    ) -> Result<Option<AttachmentUploadRecord>, String>;
    fn record_attachment_offset(
        &self,
        attachment_id: &str,
        offset: i64,
    ) -> Result<Vec<i64>, String>;
    /// Forget what has landed, so that every byte of the upload is sent again.
    fn forget_attachment_offsets(&self, attachment_id: &str) -> Result<(), String>;
    fn mark_attachment_committed(
        &self,
        attachment_id: &str,
        committed_at: i64,
    ) -> Result<(), String>;
    fn mark_attachment_expired(&self, attachment_id: &str, expired_at: i64) -> Result<(), String>;
    /// One page of reap candidates after `after`, at most `limit` rows, in
    /// `(created_at, attachment_id)` order.
    fn attachment_reap_candidates(
        &self,
        now: i64,
        committed_cutoff: i64,
        after: Option<(i64, &str)>,
        limit: usize,
    ) -> Result<Vec<AttachmentUploadRecord>, String>;
    /// Re-ask the reap predicate for one upload. GC selects candidates before it
    /// holds their locks, so a selection can be stale by the time it acts on it;
    /// this is the bounded recheck it makes under the lock.
    fn attachment_is_reapable(
        &self,
        attachment_id: &str,
        now: i64,
        committed_cutoff: i64,
    ) -> Result<bool, String>;
    fn prune_expired_attachments(&self, cutoff: i64) -> Result<usize, String>;
    /// Which of these delivery-pin ids may be unlinked: no effect intent names
    /// them and their upload row is gone or expired at or before the cutoff.
    fn releasable_attachment_pins(
        &self,
        pin_ids: &[String],
        expired_cutoff: i64,
    ) -> Result<Vec<String>, String>;
    /// The same question, asked afresh under all candidate upload locks.
    fn attachment_pins_releasable_now(
        &self,
        pin_ids: &[String],
        expired_cutoff: i64,
    ) -> Result<Vec<String>, String>;
}

impl AttachmentsStore for AlfonsoCoreStore {
    fn attachment_max_bytes_config(&self) -> Result<Option<String>, String> {
        AlfonsoCoreStore::load_module_config(self, "attachments").map_err(|error| error.to_string())
    }

    fn begin_attachment_upload(
        &self,
        input: &CreateAttachmentUpload,
    ) -> Result<(AttachmentUploadRecord, bool), String> {
        AlfonsoCoreStore::begin_attachment_upload(self, input).map_err(|error| error.to_string())
    }

    fn delete_attachment_upload(&self, attachment_id: &str) -> Result<(), String> {
        AlfonsoCoreStore::delete_attachment_upload(self, attachment_id)
            .map_err(|error| error.to_string())
    }

    fn attachment_upload(
        &self,
        attachment_id: &str,
    ) -> Result<Option<AttachmentUploadRecord>, String> {
        AlfonsoCoreStore::attachment_upload(self, attachment_id).map_err(|error| error.to_string())
    }

    fn record_attachment_offset(
        &self,
        attachment_id: &str,
        offset: i64,
    ) -> Result<Vec<i64>, String> {
        AlfonsoCoreStore::record_attachment_offset(self, attachment_id, offset)
            .map_err(|error| error.to_string())
    }

    fn forget_attachment_offsets(&self, attachment_id: &str) -> Result<(), String> {
        AlfonsoCoreStore::forget_attachment_offsets(self, attachment_id)
            .map_err(|error| error.to_string())
    }

    fn mark_attachment_committed(
        &self,
        attachment_id: &str,
        committed_at: i64,
    ) -> Result<(), String> {
        AlfonsoCoreStore::mark_attachment_committed(self, attachment_id, committed_at)
            .map_err(|error| error.to_string())
    }

    fn mark_attachment_expired(&self, attachment_id: &str, expired_at: i64) -> Result<(), String> {
        AlfonsoCoreStore::mark_attachment_expired(self, attachment_id, expired_at)
            .map_err(|error| error.to_string())
    }

    fn attachment_reap_candidates(
        &self,
        now: i64,
        committed_cutoff: i64,
        after: Option<(i64, &str)>,
        limit: usize,
    ) -> Result<Vec<AttachmentUploadRecord>, String> {
        AlfonsoCoreStore::attachment_reap_candidates(self, now, committed_cutoff, after, limit)
            .map_err(|error| error.to_string())
    }

    fn attachment_is_reapable(
        &self,
        attachment_id: &str,
        now: i64,
        committed_cutoff: i64,
    ) -> Result<bool, String> {
        AlfonsoCoreStore::attachment_is_reapable(self, attachment_id, now, committed_cutoff)
            .map_err(|error| error.to_string())
    }

    fn prune_expired_attachments(&self, cutoff: i64) -> Result<usize, String> {
        AlfonsoCoreStore::prune_expired_attachments(self, cutoff).map_err(|error| error.to_string())
    }

    fn releasable_attachment_pins(
        &self,
        pin_ids: &[String],
        expired_cutoff: i64,
    ) -> Result<Vec<String>, String> {
        AlfonsoCoreStore::releasable_attachment_pins(self, pin_ids, expired_cutoff)
            .map_err(|error| error.to_string())
    }

    fn attachment_pins_releasable_now(
        &self,
        pin_ids: &[String],
        expired_cutoff: i64,
    ) -> Result<Vec<String>, String> {
        AlfonsoCoreStore::attachment_pins_releasable_now(self, pin_ids, expired_cutoff)
            .map_err(|error| error.to_string())
    }
}

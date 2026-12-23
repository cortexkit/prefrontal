//! Attachment query and delivery-mutation entry points.

use std::path::{Path, PathBuf};

use super::commands::{spool_file, AttachmentOpError};
use super::{Attachments, AttachmentsStore};

/// Bytes and media type from one committed attachment upload.
pub struct CommittedAttachment {
    pub bytes: Vec<u8>,
    pub mime: String,
}

impl Attachments {
    /// Pin a committed attachment before delivery effect minting. The component
    /// keeps the upload lock while it checks and links the spool bytes.
    pub fn pin_committed_attachment_for_delivery(
        &self,
        store: &dyn AttachmentsStore,
        attachment_id: &str,
    ) -> Result<(), AttachmentOpError> {
        self.pin_committed_attachment_for_delivery_at(
            store,
            attachment_id,
            &attachment_spool_location(),
        )
    }

    pub fn pin_committed_attachment_for_delivery_at(
        &self,
        store: &dyn AttachmentsStore,
        attachment_id: &str,
        spool: &Path,
    ) -> Result<(), AttachmentOpError> {
        // A malformed id names no row, so it is refused with the same absence a
        // lookup would report, before it can enter the upload lock map.
        if !is_attachment_id(attachment_id) {
            return Err(AttachmentOpError::missing(attachment_id, None));
        }
        self.with_upload_mutation(attachment_id, || {
            let upload = store
                .attachment_upload(attachment_id)
                .map_err(AttachmentOpError::store)?;
            let Some(upload) = upload else {
                return Err(AttachmentOpError::missing(attachment_id, None));
            };
            if upload.state != "committed" {
                return Err(AttachmentOpError {
                    code: "attachment_incomplete",
                    message: format!("attachment {attachment_id} is not committed"),
                });
            }

            let pinned_folder = spool.join(DELIVERY_PINNED_DIRECTORY);
            crate::private_state::create_private_dir(&pinned_folder)
                .map_err(AttachmentOpError::store)?;
            let pinned = pinned_folder.join(attachment_id);
            if pinned.is_file() {
                return Ok(());
            }

            let source = spool_file(spool, attachment_id);
            if let Err(error) = std::fs::metadata(&source) {
                return if error.kind() == std::io::ErrorKind::NotFound {
                    Err(AttachmentOpError::missing(attachment_id, Some(&upload)))
                } else {
                    Err(AttachmentOpError::store(error))
                };
            }
            match std::fs::hard_link(&source, &pinned) {
                Ok(()) => Ok(()),
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => Ok(()),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    Err(AttachmentOpError::missing(attachment_id, Some(&upload)))
                }
                Err(error) => Err(AttachmentOpError::store(error)),
            }
        })
    }

    /// The attachment-id syntax check (`att_` followed by hex digits) for
    /// readers outside this domain, such as the full-resolution attachment
    /// viewer, so they accept and refuse the same ids the staging commands do.
    pub fn is_attachment_id(name: &str) -> bool {
        is_attachment_id(name)
    }
}

/// Read bytes only from a committed upload row and its fixed module spool.
/// Unknown, expired, staging, and GC'd attachments are expected absence, not
/// operation errors.
#[cfg(test)]
pub fn read_committed_attachment_at(
    store: &dyn AttachmentsStore,
    attachment_id: &str,
    spool: &Path,
) -> Result<Option<CommittedAttachment>, AttachmentOpError> {
    if !is_attachment_id(attachment_id) {
        return Ok(None);
    }
    let Some(upload) = store
        .attachment_upload(attachment_id)
        .map_err(AttachmentOpError::store)?
    else {
        return Ok(None);
    };
    if upload.state != "committed" {
        return Ok(None);
    }
    match std::fs::read(spool_file(spool, attachment_id)) {
        Ok(bytes) => Ok(Some(CommittedAttachment {
            bytes,
            mime: upload.mime,
        })),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(AttachmentOpError::store(error)),
    }
}

/// Whether `name` has the shape of a module-minted attachment id: `att_`
/// followed by hex digits. Such ids are safe to use as one path component.
pub(super) fn is_attachment_id(name: &str) -> bool {
    name.strip_prefix("att_").is_some_and(|digits| {
        !digits.is_empty() && digits.bytes().all(|byte| byte.is_ascii_hexdigit())
    })
}

pub const ATTACHMENT_SPOOL_DIRECTORY: &str = "attachments";
/// Folder inside the spool holding the hard links delivery reads from. The
/// host's effect executor reads the same name.
pub(super) const DELIVERY_PINNED_DIRECTORY: &str = "delivery-pinned";

/// Fixed attachment staging location used by the management dispatcher and
/// delivery adoption boundary.
pub fn attachment_spool_location() -> PathBuf {
    if let Some(location) = std::env::var_os("PREFRONTAL_ATTACHMENT_SPOOL_DIR") {
        let _ = crate::test_paths::scratch_path("attachments");
        if prefrontal_core_store::test_ambient_root().is_some() {
            // A daemon fixture chooses the spool before its supervised child's
            // pid exists. Explicit paths may span process-owned fixture trees,
            // but must still resolve inside the shared test scratch container.
            let message = "test attachment override must be under the shared scratch root";
            let root =
                std::fs::canonicalize(prefrontal_core_store::shared_scratch_root()).expect(message);
            let location = canonical_override_path(Path::new(&location)).expect(message);
            assert!(location.starts_with(root), "{message}");
            return location;
        }
        return PathBuf::from(location);
    }
    if let Some(root) = crate::test_paths::scratch_path("attachments") {
        return root;
    }
    PathBuf::from(cortexkit_store_types::resolve_data_home())
        .join(prefrontal_core::DATA_DIRECTORY)
        .join(ATTACHMENT_SPOOL_DIRECTORY)
}

/// Resolve existing ancestors before admitting a not-yet-created spool. Do not
/// create anything while checking the fence: even an oversized upload must not
/// write a directory outside scratch. Dangling symlinks and unresolved parent
/// traversal fail closed rather than being treated as harmless missing leaves.
fn canonical_override_path(path: &Path) -> Option<PathBuf> {
    let mut ancestor = path;
    let mut missing = Vec::new();
    loop {
        match std::fs::symlink_metadata(ancestor) {
            Ok(_) => break,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                missing.push(ancestor.file_name()?);
                ancestor = ancestor.parent()?;
            }
            Err(_) => return None,
        }
    }
    let mut resolved = std::fs::canonicalize(ancestor).ok()?;
    for name in missing.into_iter().rev() {
        resolved.push(name);
    }
    Some(resolved)
}

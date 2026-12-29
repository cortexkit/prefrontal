//! Asynchronous, finite recovery for attachment-owned spool rows.

use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use std::collections::VecDeque;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use prefrontal_core_store::{AlfonsoCoreStore, AttachmentUploadRecord};

use crate::schedule_driver_contract::{
    DomainDriver, RecoveryBudget, RecoveryPassResult, RecoveryWake,
};

use super::commands::{
    AttachmentOpError, EXPIRED_ROW_RETENTION_MS, UNENQUEUED_COMMITTED_RETENTION_MS,
};
use super::{Attachments, AttachmentsStore};

/// The refreshed ownership census assigns exactly one attachment recovery
/// driver. It reaps only attachment upload and spool rows.
pub const ATTACHMENTS_RECOVERY_DRIVER_COUNT: usize = 1;
/// One cadence invocation may reap at most this many attachment rows.
pub const ATTACHMENTS_RECOVERY_WORK_ITEM_LIMIT: usize = 64;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AttachmentGcReport {
    pub processed: usize,
    /// Candidates whose reap failed this pass. They do not count as processed
    /// and do not spend the budget; the next pass tries them again.
    pub failed: usize,
    pub more_work: bool,
}

/// Component-owned recovery driver for bounded attachment spool maintenance.
pub struct AttachmentsRecoveryDriver {
    component: Attachments,
    store: Arc<AlfonsoCoreStore>,
    now: i64,
    report: AttachmentGcReport,
}

#[derive(Default)]
pub(super) struct PinSweep {
    folder: PathBuf,
    candidates: VecDeque<String>,
}

impl Attachments {
    pub fn recovery_driver(
        &self,
        store: Arc<AlfonsoCoreStore>,
        now: i64,
    ) -> AttachmentsRecoveryDriver {
        AttachmentsRecoveryDriver {
            component: self.clone(),
            store,
            now,
            report: AttachmentGcReport {
                processed: 0,
                failed: 0,
                more_work: false,
            },
        }
    }

    fn run_gc_at(
        &self,
        store: &dyn AttachmentsStore,
        spool: &std::path::Path,
        now: i64,
        budget: RecoveryBudget,
    ) -> Result<AttachmentGcReport, AttachmentOpError> {
        let work_item_limit = budget.work_item_limit().get();
        let committed_cutoff = now.saturating_sub(UNENQUEUED_COMMITTED_RETENTION_MS);
        // One row past the budget tells the pass whether work remains without
        // reading every candidate.
        let page_size = work_item_limit.saturating_add(1);
        let mut processed = 0;
        let mut failed = 0;
        let mut more_work = false;
        let mut cursor: Option<(i64, String)> = None;

        // Candidates are walked in key order with a cursor, and only a successful
        // reap spends the budget. A row that fails every time (an unremovable
        // spool entry, say) is logged and stepped over; it cannot use up the
        // budget or stop the rows behind it. Every row is visited at most once
        // per pass, so the walk stays finite however many rows fail.
        'pages: loop {
            let page = store
                .attachment_reap_candidates(
                    now,
                    committed_cutoff,
                    cursor
                        .as_ref()
                        .map(|(created_at, id)| (*created_at, id.as_str())),
                    page_size,
                )
                .map_err(AttachmentOpError::store)?;
            let exhausted = page.len() < page_size;
            for upload in page {
                if processed == work_item_limit {
                    more_work = true;
                    break 'pages;
                }
                cursor = Some((upload.created_at, upload.attachment_id.clone()));
                match self.reap_candidate(store, spool, &upload, now, committed_cutoff) {
                    // A candidate that stopped qualifying is work done, not work
                    // skipped: counting it keeps the budget honest against a list
                    // that churns.
                    Ok(()) => processed += 1,
                    Err(error) => {
                        failed += 1;
                        eprintln!(
                            "[{PREFRONTAL_MODULE_ID}] WARN: attachment reap failed: id={} code={} {}",
                            upload.attachment_id, error.code, error.message
                        );
                    }
                }
            }
            if exhausted {
                break;
            }
        }

        if !more_work {
            let (released, pins_remain) =
                self.release_delivery_pins(store, spool, now, work_item_limit - processed);
            processed += released;
            more_work = pins_remain;
        }

        if !more_work {
            store
                .prune_expired_attachments(now.saturating_sub(EXPIRED_ROW_RETENTION_MS))
                .map_err(AttachmentOpError::store)?;
        }

        Ok(AttachmentGcReport {
            processed,
            failed,
            more_work,
        })
    }

    fn reap_candidate(
        &self,
        store: &dyn AttachmentsStore,
        spool: &std::path::Path,
        upload: &AttachmentUploadRecord,
        now: i64,
        committed_cutoff: i64,
    ) -> Result<(), AttachmentOpError> {
        let age = now.saturating_sub(upload.created_at);
        self.with_upload_mutation(&upload.attachment_id, || {
            // The selection above is a reading taken WITHOUT this lock, and
            // expire_upload unlinks the spool before it writes any state. A
            // commit that took this lock in between has already been told it
            // succeeded, so acting on the stale row deleted acknowledged
            // bytes. Ask again now that the writer cannot move.
            if !store
                .attachment_is_reapable(&upload.attachment_id, now, committed_cutoff)
                .map_err(AttachmentOpError::store)?
            {
                return Ok(());
            }
            super::commands::expire_upload(store, spool, upload, now)?;
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] attachment reap: id={} state={} age_ms={age}",
                upload.attachment_id, upload.state
            );
            Ok(())
        })
    }

    /// Unlink delivery pins nothing can read any more, checking at most
    /// `budget` candidates. Returns how many were processed and whether releasable
    /// pins remain beyond the budget.
    ///
    /// Delivery makes a hard link under `delivery-pinned/` so the host can read
    /// the bytes after staging GC and artifact adoption have removed the staging
    /// name. Nothing else ever removes that link, so without this sweep every
    /// delivered file stayed on disk for good. The store decides which pins are
    /// releasable (see `releasable_attachment_pins`); a pin that fails to unlink
    /// is logged and skipped like a failed reap.
    fn release_delivery_pins(
        &self,
        store: &dyn AttachmentsStore,
        spool: &std::path::Path,
        now: i64,
        budget: usize,
    ) -> (usize, bool) {
        let pinned_folder = spool.join(super::queries::DELIVERY_PINNED_DIRECTORY);
        let expired_cutoff = now.saturating_sub(EXPIRED_ROW_RETENTION_MS);
        // Continue a discovery pass across budgeted laps. A failed unlink is
        // tried on the next discovery pass rather than ahead of every later pin.
        let (batch, more) = {
            let mut sweep = self.pin_sweep.lock().unwrap();
            if sweep.folder != pinned_folder || sweep.candidates.is_empty() {
                *sweep = PinSweep {
                    candidates: discover_delivery_pins(store, &pinned_folder, expired_cutoff)
                        .into(),
                    folder: pinned_folder.clone(),
                };
            }
            let count = budget.min(sweep.candidates.len());
            let batch: Vec<_> = sweep.candidates.drain(..count).collect();
            let more = !sweep.candidates.is_empty();
            if !more {
                *sweep = PinSweep::default();
            }
            (batch, more)
        };
        if batch.is_empty() {
            return (0, more);
        }
        self.with_upload_mutations(&batch, || {
            let current = match store.attachment_pins_releasable_now(&batch, expired_cutoff) {
                Ok(ids) => ids.into_iter().collect::<std::collections::HashSet<_>>(),
                Err(error) => {
                    eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: attachment pin release failed: {error}");
                    return (0, more);
                }
            };
            let mut released = 0;
            for attachment_id in &batch {
                if current.contains(attachment_id) {
                    if let Err(error) = std::fs::remove_file(pinned_folder.join(attachment_id)) {
                        if error.kind() != std::io::ErrorKind::NotFound {
                            eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: attachment pin release failed: id={attachment_id} {error}");
                            continue;
                        }
                    }
                }
                // Rechecked candidates that no longer qualify still spend budget.
                released += 1;
            }
            (released, more)
        })
    }
}

fn discover_delivery_pins(store: &dyn AttachmentsStore, folder: &Path, cutoff: i64) -> Vec<String> {
    let entries = match std::fs::read_dir(folder) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Vec::new(),
        Err(error) => {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: attachment pin sweep cannot list {}: {error}",
                folder.display()
            );
            return Vec::new();
        }
    };
    // Only names the module could have minted belong to the spool collector.
    let ids: Vec<_> = entries
        .filter_map(|entry| entry.ok()?.file_name().into_string().ok())
        .filter(|name| super::queries::is_attachment_id(name))
        .collect();
    match store.releasable_attachment_pins(&ids, cutoff) {
        Ok(mut ids) => {
            ids.sort_unstable();
            ids.dedup();
            ids
        }
        Err(error) => {
            eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: attachment pin sweep query failed: {error}");
            Vec::new()
        }
    }
}

impl AttachmentsRecoveryDriver {
    pub fn take_processed(&mut self) -> usize {
        std::mem::take(&mut self.report.processed)
    }
}

impl DomainDriver for AttachmentsRecoveryDriver {
    fn domain_name(&self) -> &'static str {
        "attachments"
    }

    async fn run_recovery_pass(&mut self, budget: RecoveryBudget) -> RecoveryPassResult {
        self.report = match self.component.run_gc_at(
            self.store.as_ref(),
            &super::queries::attachment_spool_location(),
            self.now,
            budget,
        ) {
            Ok(report) => report,
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: attachment GC failed: {}",
                    error.message
                );
                AttachmentGcReport {
                    processed: 0,
                    failed: 0,
                    more_work: false,
                }
            }
        };
        if self.report.more_work {
            RecoveryPassResult::more_work(
                NonZeroUsize::new(1).expect("one remaining attachment recovery item"),
                RecoveryWake::WakeAt(self.now),
            )
        } else {
            RecoveryPassResult::complete()
        }
    }
}

#[cfg(any(test, feature = "test-support"))]
pub fn run_gc_at(
    component: &Attachments,
    store: &dyn AttachmentsStore,
    spool: &std::path::Path,
    now: i64,
    budget: RecoveryBudget,
) -> Result<AttachmentGcReport, AttachmentOpError> {
    component.run_gc_at(store, spool, now, budget)
}

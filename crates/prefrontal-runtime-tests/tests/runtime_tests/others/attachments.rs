//! Attachment domain behavior tests.

mod upload_vectors;

use crate::attachments::state;
use std::path::{Path, PathBuf};

use base64::Engine;
use prefrontal_core_store::{dev_descriptor, AlfonsoCoreStore};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use std::num::NonZeroUsize;

use crate::schedule_driver_contract::RecoveryBudget;

use crate::attachments::commands::{
    dispatch_at, EXPIRED_ROW_RETENTION_MS, STAGING_TTL_MS, UNENQUEUED_COMMITTED_RETENTION_MS,
};
use crate::attachments::recovery::run_gc_at;
use crate::attachments::{
    advertised_operations, handles, shared_attachments, ATTACHMENT_CHUNK_BYTES,
};

fn with_spool_override<T>(path: &Path, body: impl FnOnce() -> T) -> T {
    let _lock = crate::knowhow::TEST_ENV_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    struct Restore(Option<std::ffi::OsString>);
    impl Drop for Restore {
        fn drop(&mut self) {
            match &self.0 {
                Some(value) => std::env::set_var("PREFRONTAL_ATTACHMENT_SPOOL_DIR", value),
                None => std::env::remove_var("PREFRONTAL_ATTACHMENT_SPOOL_DIR"),
            }
        }
    }
    let _restore = Restore(std::env::var_os("PREFRONTAL_ATTACHMENT_SPOOL_DIR"));
    std::env::set_var("PREFRONTAL_ATTACHMENT_SPOOL_DIR", path);
    body()
}

fn explicit_spool_fixture(label: &str) -> PathBuf {
    let root = std::fs::canonicalize(prefrontal_core_store::shared_scratch_root()).unwrap();
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let path = root.join(format!(
        "attachment-spool-{label}-{}-{nonce}",
        std::process::id()
    ));
    std::fs::create_dir(&path).unwrap();
    path
}

#[test]
fn explicit_attachment_root_can_be_shared_across_test_processes_before_creation() {
    let fixture = explicit_spool_fixture("shared");
    let spool = fixture.join("new/attachments");
    assert!(!spool.exists());
    assert!(!spool.starts_with(prefrontal_core_store::enable_test_ambient_root()));
    let resolved = with_spool_override(&spool, crate::attachments::attachment_spool_location);
    assert_eq!(resolved, spool);
    assert!(
        !spool.exists(),
        "checking the fence must not create a spool"
    );
    std::fs::remove_dir(fixture).unwrap();
}

#[test]
fn explicit_attachment_root_outside_shared_scratch_is_refused() {
    let root = std::fs::canonicalize(prefrontal_core_store::shared_scratch_root()).unwrap();
    let outside = root.parent().unwrap();
    let result = with_spool_override(outside, || {
        std::panic::catch_unwind(crate::attachments::attachment_spool_location)
    });
    let panic = result.expect_err("an explicit path outside test scratch must be refused");
    let message = panic
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| panic.downcast_ref::<&str>().copied())
        .unwrap();
    assert!(message.contains("test attachment override must be under the shared scratch root"));
}

// A Unix symlink must not redirect an attachment out of shared scratch.
#[cfg(unix)]
#[test]
fn explicit_attachment_symlink_cannot_escape_shared_scratch() {
    let fixture = explicit_spool_fixture("escape");
    let outside = fixture.parent().unwrap().parent().unwrap();
    let link = fixture.join("outside");
    std::os::unix::fs::symlink(outside, &link).unwrap();
    for location in [&link, &link.join("not-created-spool")] {
        let result = with_spool_override(location, || {
            std::panic::catch_unwind(crate::attachments::attachment_spool_location)
        });
        assert!(
            result.is_err(),
            "a lexical scratch prefix must not admit a symlink escape"
        );
    }
    std::fs::remove_file(link).unwrap();
    std::fs::remove_dir(fixture).unwrap();
}

// A Unix symlink to an attachment inside scratch resolves to its target.
#[cfg(unix)]
#[test]
fn explicit_attachment_symlink_within_shared_scratch_returns_its_resolved_path() {
    let fixture = explicit_spool_fixture("alias");
    let target = fixture.join("target");
    std::fs::create_dir(&target).unwrap();
    let link = fixture.join("alias");
    std::os::unix::fs::symlink(&target, &link).unwrap();
    let resolved = with_spool_override(&link, crate::attachments::attachment_spool_location);
    assert_eq!(resolved, target);
    std::fs::remove_file(link).unwrap();
    std::fs::remove_dir(target).unwrap();
    std::fs::remove_dir(fixture).unwrap();
}

#[test]
fn shared_attachments_reuses_the_domain_component_without_exposing_locks() {
    let first = shared_attachments();
    let second = shared_attachments();

    let attachment_id = format!("att_shared_{}", std::process::id());
    // The second handle sees the first handle's lock while the mutation runs,
    // so both share one map; the entry is retired once the mutation finishes.
    let result = first.with_upload_mutation(&attachment_id, || {
        assert!(second.has_upload_lock(&attachment_id));
        11
    });
    assert_eq!(result, 11);
    assert!(!second.has_upload_lock(&attachment_id));
}

/// A caller-named id that the store could never have minted is refused before
/// the upload lock is taken. The proof holds that id's lock from another thread:
/// a call that still took the lock would block behind it instead of answering.
#[test]
fn malformed_attachment_ids_are_refused_without_taking_an_upload_lock() {
    let (store, spool) = rig("malformed-id");
    let store = std::sync::Arc::new(store);
    let attachment_id = format!("../att_escape_{}", std::process::id());
    let (held_tx, held_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let holder = {
        let attachment_id = attachment_id.clone();
        std::thread::spawn(move || {
            shared_attachments().with_upload_mutation(&attachment_id, || {
                held_tx.send(()).unwrap();
                let _ = release_rx.recv();
            });
        })
    };
    held_rx.recv().unwrap();

    let (answer_tx, answer_rx) = std::sync::mpsc::channel();
    let caller = {
        let (store, spool, attachment_id) = (store.clone(), spool.clone(), attachment_id.clone());
        std::thread::spawn(move || {
            for method in [
                "attachment.append",
                "attachment.status",
                "attachment.commit",
            ] {
                let error = dispatch_at(
                    method,
                    json!({ "attachment_id": attachment_id, "offset": 0, "bytes_b64": "AA==" }),
                    store.as_ref(),
                    &spool,
                    100,
                    None,
                )
                .unwrap_err();
                answer_tx.send((method, error.code)).unwrap();
            }
            let error = shared_attachments()
                .pin_committed_attachment_for_delivery_at(store.as_ref(), &attachment_id, &spool)
                .unwrap_err();
            answer_tx.send(("pin", error.code)).unwrap();
        })
    };
    let mut answers = Vec::new();
    for _ in 0..4 {
        match answer_rx.recv_timeout(std::time::Duration::from_secs(2)) {
            Ok(answer) => answers.push(answer),
            Err(_) => break,
        }
    }
    release_tx.send(()).unwrap();
    holder.join().unwrap();
    caller.join().unwrap();
    assert_eq!(
        answers,
        vec![
            ("attachment.append", "attachment_unknown"),
            ("attachment.status", "attachment_unknown"),
            ("attachment.commit", "attachment_unknown"),
            ("pin", "attachment_missing"),
        ],
        "a malformed id waited on the upload lock instead of being refused first"
    );
}

/// A well-formed id with no row is looked up under its lock, but the entry is
/// retired with the call, so naming unknown ids cannot grow the lock map.
#[test]
fn unknown_attachment_ids_leave_no_upload_lock_behind() {
    let (store, spool) = rig("unknown-id");
    let attachment_id = format!("att_{:x}dead", std::process::id());
    for method in [
        "attachment.append",
        "attachment.status",
        "attachment.commit",
    ] {
        let error = dispatch_at(
            method,
            json!({ "attachment_id": attachment_id, "offset": 0, "bytes_b64": "AA==" }),
            &store,
            &spool,
            100,
            None,
        )
        .unwrap_err();
        assert_eq!(error.code, "attachment_unknown", "{method}");
        assert!(
            !shared_attachments().has_upload_lock(&attachment_id),
            "{method} left a lock entry for an unknown id"
        );
    }
}

/// An explicit ceiling replaces the stored one, so a broken stored value must
/// not fail a begin that never needed it.
#[test]
fn begin_with_a_max_bytes_override_does_not_read_the_stored_ceiling() {
    use prefrontal_core::manager::store::ManagerTaskStore;

    let (store, spool) = rig("override-skips-config");
    store
        .save_module_config("attachments", r#"{"max_bytes": 0}"#, 1)
        .unwrap();
    let params = json!({ "sha256": "a".repeat(64), "size": 10, "mime": "image/png" });
    let stored = dispatch_at(
        "attachment.begin",
        params.clone(),
        &store,
        &spool,
        100,
        None,
    )
    .unwrap_err();
    assert_eq!(stored.code, "store_error");

    let overridden = dispatch_at("attachment.begin", params, &store, &spool, 100, Some(100))
        .expect("the override is the ceiling; the stored value is never consulted");
    assert_eq!(overridden["max_bytes"], 100);
}

fn fixture(size: usize) -> Vec<u8> {
    (0..size).map(|index| (index % 251) as u8).collect()
}

fn digest(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn rig(label: &str) -> (AlfonsoCoreStore, PathBuf) {
    // nanos: cross-run uniqueness under pid reuse
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .subsec_nanos();
    let base = prefrontal_test_support::scratch_root().join(format!(
        "prefrontal-attachment-module-{label}-{}-{nanos}-{label}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&base);
    std::fs::create_dir_all(&base).unwrap();
    let store = prefrontal_core_store::open_migrated_for_tests(&dev_descriptor(
        prefrontal_core::MODULE_ID,
        base.join("store.sqlite").to_string_lossy(),
    ))
    .unwrap();
    (store, base.join("attachments"))
}

fn begin_fixture(store: &AlfonsoCoreStore, spool: &Path, bytes: &[u8], now: i64) -> String {
    dispatch_at(
        "attachment.begin",
        json!({
            "sha256": digest(bytes),
            "size": bytes.len(),
            "mime": "application/pdf",
        }),
        store,
        spool,
        now,
        Some(2 * 1024 * 1024),
    )
    .unwrap()["attachment_id"]
        .as_str()
        .unwrap()
        .to_owned()
}

/// `begin` must reach the store ONCE. Adopt-or-mint used to be a lookup followed
/// by a create, which released the connection between them, so two concurrent
/// begins for the same bytes both saw absence and both minted; the newer row
/// then won every later lookup and a retry resumed an empty spool while the
/// acknowledged chunks sat under the older id. The window is the gap
/// between two store calls, so the defensible property is that there is only
/// one: a thread race cannot be made deterministic here, but this can.
#[test]
fn begin_reaches_the_store_once_so_no_window_exists_between_lookup_and_mint() {
    use crate::attachments::AttachmentsStore;
    use prefrontal_core_store::{AttachmentUploadRecord, CreateAttachmentUpload};
    use std::sync::Mutex;

    struct CallLog {
        store: AlfonsoCoreStore,
        calls: Mutex<Vec<&'static str>>,
    }

    impl AttachmentsStore for CallLog {
        fn begin_attachment_upload(
            &self,
            input: &CreateAttachmentUpload,
        ) -> Result<(AttachmentUploadRecord, bool), String> {
            self.calls.lock().unwrap().push("begin");
            AttachmentsStore::begin_attachment_upload(&self.store, input)
        }
        fn attachment_max_bytes_config(&self) -> Result<Option<String>, String> {
            AttachmentsStore::attachment_max_bytes_config(&self.store)
        }
        fn delete_attachment_upload(&self, attachment_id: &str) -> Result<(), String> {
            AttachmentsStore::delete_attachment_upload(&self.store, attachment_id)
        }
        fn attachment_upload(
            &self,
            attachment_id: &str,
        ) -> Result<Option<AttachmentUploadRecord>, String> {
            AttachmentsStore::attachment_upload(&self.store, attachment_id)
        }
        fn record_attachment_offset(
            &self,
            attachment_id: &str,
            offset: i64,
        ) -> Result<Vec<i64>, String> {
            AttachmentsStore::record_attachment_offset(&self.store, attachment_id, offset)
        }
        fn forget_attachment_offsets(&self, attachment_id: &str) -> Result<(), String> {
            AttachmentsStore::forget_attachment_offsets(&self.store, attachment_id)
        }
        fn mark_attachment_committed(
            &self,
            attachment_id: &str,
            committed_at: i64,
        ) -> Result<(), String> {
            AttachmentsStore::mark_attachment_committed(&self.store, attachment_id, committed_at)
        }
        fn mark_attachment_expired(
            &self,
            attachment_id: &str,
            expired_at: i64,
        ) -> Result<(), String> {
            AttachmentsStore::mark_attachment_expired(&self.store, attachment_id, expired_at)
        }
        fn attachment_reap_candidates(
            &self,
            now: i64,
            committed_cutoff: i64,
            after: Option<(i64, &str)>,
            limit: usize,
        ) -> Result<Vec<AttachmentUploadRecord>, String> {
            AttachmentsStore::attachment_reap_candidates(
                &self.store,
                now,
                committed_cutoff,
                after,
                limit,
            )
        }
        fn attachment_is_reapable(
            &self,
            attachment_id: &str,
            now: i64,
            committed_cutoff: i64,
        ) -> Result<bool, String> {
            AttachmentsStore::attachment_is_reapable(
                &self.store,
                attachment_id,
                now,
                committed_cutoff,
            )
        }
        fn prune_expired_attachments(&self, cutoff: i64) -> Result<usize, String> {
            AttachmentsStore::prune_expired_attachments(&self.store, cutoff)
        }
        fn releasable_attachment_pins(
            &self,
            pin_ids: &[String],
            expired_cutoff: i64,
        ) -> Result<Vec<String>, String> {
            AttachmentsStore::releasable_attachment_pins(&self.store, pin_ids, expired_cutoff)
        }
        fn attachment_pins_releasable_now(
            &self,
            pin_ids: &[String],
            expired_cutoff: i64,
        ) -> Result<Vec<String>, String> {
            AttachmentsStore::attachment_pins_releasable_now(&self.store, pin_ids, expired_cutoff)
        }
    }

    let (store, spool) = rig("begin-one-call");
    let seam = CallLog {
        store,
        calls: Mutex::new(Vec::new()),
    };
    let bytes = fixture(1_000);
    let params = json!({
        "sha256": digest(&bytes),
        "size": bytes.len(),
        "mime": "application/pdf",
    });

    let minted = dispatch_at(
        "attachment.begin",
        params.clone(),
        &seam,
        &spool,
        1_000,
        Some(2 * 1024 * 1024),
    )
    .unwrap();
    assert_eq!(
        *seam.calls.lock().unwrap(),
        vec!["begin"],
        "a mint must reach the store through one adopt-or-mint call"
    );

    seam.calls.lock().unwrap().clear();
    let adopted = dispatch_at(
        "attachment.begin",
        params,
        &seam,
        &spool,
        1_001,
        Some(2 * 1024 * 1024),
    )
    .unwrap();
    assert_eq!(
        *seam.calls.lock().unwrap(),
        vec!["begin"],
        "an adopt must reach the store through the same one call"
    );
    assert_eq!(adopted["attachment_id"], minted["attachment_id"]);
    assert_eq!(adopted["resumed"], json!(true));
    let _ = std::fs::remove_dir_all(spool.parent().unwrap());
}

/// GC selects its candidates BEFORE it takes each upload's lock, and the expire
/// helper unlinks the spool before writing any state. A commit that wins the
/// lock in between has already been told it succeeded - so acting on the stale
/// selection deleted the bytes of an acknowledged commit and left the row
/// `expired`. Both owners were individually correct: the candidate
/// query was true when it ran, and the commit was true when it ran. The missing
/// span is eligibility-read to destructive-action.
#[test]
fn gc_rechecks_eligibility_under_the_lock_so_a_won_commit_keeps_its_bytes() {
    use crate::attachments::AttachmentsStore;
    use prefrontal_core_store::{AttachmentUploadRecord, CreateAttachmentUpload};
    use std::sync::atomic::{AtomicBool, Ordering};

    /// Commits the upload at the moment GC has selected it and not yet locked
    /// it: the real commit path, at a time inside the TTL, exactly in the gap.
    struct CommitAfterSelection {
        store: AlfonsoCoreStore,
        spool: PathBuf,
        id: String,
        commit_at: i64,
        fired: AtomicBool,
    }

    impl AttachmentsStore for CommitAfterSelection {
        fn attachment_reap_candidates(
            &self,
            now: i64,
            cutoff: i64,
            after: Option<(i64, &str)>,
            limit: usize,
        ) -> Result<Vec<AttachmentUploadRecord>, String> {
            let selected = AttachmentsStore::attachment_reap_candidates(
                &self.store,
                now,
                cutoff,
                after,
                limit,
            )?;
            if !self.fired.swap(true, Ordering::SeqCst) {
                assert!(
                    selected
                        .iter()
                        .any(|row| row.attachment_id == self.id && row.state == "staging"),
                    "the upload must be a legitimate staging candidate when selected"
                );
                let receipt = dispatch_at(
                    "attachment.commit",
                    json!({ "attachment_id": self.id }),
                    &self.store,
                    &self.spool,
                    self.commit_at,
                    None,
                )
                .unwrap();
                assert_eq!(
                    receipt["committed"],
                    json!(true),
                    "the commit is acknowledged"
                );
                // The control: a fresh read of the same predicate no longer
                // returns it, so the staleness is the whole defect.
                assert!(
                    !AttachmentsStore::attachment_reap_candidates(
                        &self.store,
                        now,
                        cutoff,
                        None,
                        usize::MAX
                    )?
                    .iter()
                    .any(|row| row.attachment_id == self.id),
                    "a committed upload is not a fresh reap candidate"
                );
            }
            Ok(selected)
        }
        fn attachment_is_reapable(
            &self,
            attachment_id: &str,
            now: i64,
            committed_cutoff: i64,
        ) -> Result<bool, String> {
            AttachmentsStore::attachment_is_reapable(
                &self.store,
                attachment_id,
                now,
                committed_cutoff,
            )
        }
        fn attachment_max_bytes_config(&self) -> Result<Option<String>, String> {
            AttachmentsStore::attachment_max_bytes_config(&self.store)
        }
        fn begin_attachment_upload(
            &self,
            input: &CreateAttachmentUpload,
        ) -> Result<(AttachmentUploadRecord, bool), String> {
            AttachmentsStore::begin_attachment_upload(&self.store, input)
        }
        fn delete_attachment_upload(&self, attachment_id: &str) -> Result<(), String> {
            AttachmentsStore::delete_attachment_upload(&self.store, attachment_id)
        }
        fn attachment_upload(
            &self,
            attachment_id: &str,
        ) -> Result<Option<AttachmentUploadRecord>, String> {
            AttachmentsStore::attachment_upload(&self.store, attachment_id)
        }
        fn record_attachment_offset(
            &self,
            attachment_id: &str,
            offset: i64,
        ) -> Result<Vec<i64>, String> {
            AttachmentsStore::record_attachment_offset(&self.store, attachment_id, offset)
        }
        fn forget_attachment_offsets(&self, attachment_id: &str) -> Result<(), String> {
            AttachmentsStore::forget_attachment_offsets(&self.store, attachment_id)
        }
        fn mark_attachment_committed(
            &self,
            attachment_id: &str,
            committed_at: i64,
        ) -> Result<(), String> {
            AttachmentsStore::mark_attachment_committed(&self.store, attachment_id, committed_at)
        }
        fn mark_attachment_expired(
            &self,
            attachment_id: &str,
            expired_at: i64,
        ) -> Result<(), String> {
            AttachmentsStore::mark_attachment_expired(&self.store, attachment_id, expired_at)
        }
        fn prune_expired_attachments(&self, cutoff: i64) -> Result<usize, String> {
            AttachmentsStore::prune_expired_attachments(&self.store, cutoff)
        }
        fn releasable_attachment_pins(
            &self,
            pin_ids: &[String],
            expired_cutoff: i64,
        ) -> Result<Vec<String>, String> {
            AttachmentsStore::releasable_attachment_pins(&self.store, pin_ids, expired_cutoff)
        }
        fn attachment_pins_releasable_now(
            &self,
            pin_ids: &[String],
            expired_cutoff: i64,
        ) -> Result<Vec<String>, String> {
            AttachmentsStore::attachment_pins_releasable_now(&self.store, pin_ids, expired_cutoff)
        }
    }

    let (store, spool) = rig("gc-commit-race");
    let bytes = fixture(1_000);
    let created = 1_000;
    let id = begin_fixture(&store, &spool, &bytes, created);
    append_chunk(&store, &spool, &id, &bytes, 0, created + 1);

    let seam = CommitAfterSelection {
        store,
        spool,
        id,
        commit_at: created + STAGING_TTL_MS - 1,
        fired: AtomicBool::new(false),
    };
    run_gc_at(
        &shared_attachments(),
        &seam,
        &seam.spool,
        created + STAGING_TTL_MS,
        RecoveryBudget::new(NonZeroUsize::new(64).unwrap()),
    )
    .unwrap();

    let row = seam.store.attachment_upload(&seam.id).unwrap().unwrap();
    assert_eq!(
        row.state, "committed",
        "a stale staging candidate must not expire an acknowledged commit"
    );
    assert_eq!(
        std::fs::read(seam.spool.join(&seam.id)).unwrap(),
        bytes,
        "the committed bytes must survive the GC pass that selected them while staging"
    );
    let _ = std::fs::remove_dir_all(seam.spool.parent().unwrap());
}

fn append_chunk(
    store: &AlfonsoCoreStore,
    spool: &Path,
    attachment_id: &str,
    bytes: &[u8],
    offset: usize,
    now: i64,
) -> Value {
    let end = (offset + ATTACHMENT_CHUNK_BYTES as usize).min(bytes.len());
    dispatch_at(
        "attachment.append",
        json!({
            "attachment_id": attachment_id,
            "offset": offset,
            "bytes_b64": base64::engine::general_purpose::STANDARD.encode(&bytes[offset..end]),
        }),
        store,
        spool,
        now,
        None,
    )
    .unwrap()
}

#[test]
fn attachment_wire_names_are_registered_once_by_handles_and_manifest() {
    let expected = [
        "attachment.begin",
        "attachment.append",
        "attachment.status",
        "attachment.commit",
    ];
    for method in expected {
        assert!(handles(method));
    }
    assert!(!handles("manager.attachment.begin"));
    let names: Vec<String> = advertised_operations()
        .into_iter()
        .map(|operation| operation.name)
        .collect();
    assert_eq!(names, expected);
}

#[test]
fn one_megabyte_upload_lands_out_of_order_and_commits() {
    let (store, spool) = rig("out-of-order");
    let bytes = fixture(1024 * 1024);
    let id = begin_fixture(&store, &spool, &bytes, 100);
    let offsets: Vec<usize> = (0..bytes.len())
        .step_by(ATTACHMENT_CHUNK_BYTES as usize)
        .collect();
    let mut shuffled = offsets.clone();
    shuffled.rotate_left(7);
    assert_ne!(
        shuffled, offsets,
        "out-of-order delivery must actually occur"
    );
    for offset in shuffled {
        append_chunk(&store, &spool, &id, &bytes, offset, 101);
    }
    let committed = dispatch_at(
        "attachment.commit",
        json!({ "attachment_id": id }),
        &store,
        &spool,
        102,
        None,
    )
    .unwrap();
    assert_eq!(committed["committed"], true);
    assert_eq!(committed["size"], bytes.len());
    assert_eq!(committed["sha256"], digest(&bytes));
}

#[test]
fn drop_and_resume_status_resends_only_missing_chunks() {
    let (store, spool) = rig("resume");
    let bytes = fixture(1024 * 1024);
    let id = begin_fixture(&store, &spool, &bytes, 100);
    let offsets: Vec<usize> = (0..bytes.len())
        .step_by(ATTACHMENT_CHUNK_BYTES as usize)
        .collect();
    let landed_count = 8;
    for offset in offsets.iter().take(landed_count) {
        append_chunk(&store, &spool, &id, &bytes, *offset, 101);
    }
    let status = dispatch_at(
        "attachment.status",
        json!({ "attachment_id": id }),
        &store,
        &spool,
        102,
        None,
    )
    .unwrap();
    let landed = status["landed_offsets"].as_array().unwrap();
    let missing: Vec<usize> = offsets
        .iter()
        .copied()
        .filter(|offset| {
            !landed
                .iter()
                .any(|value| value.as_u64() == Some(*offset as u64))
        })
        .collect();
    assert_eq!(missing.len(), offsets.len() - landed_count);
    for offset in &missing {
        append_chunk(&store, &spool, &id, &bytes, *offset, 103);
    }
    assert_eq!(missing.len(), offsets.len() - landed_count);
}

#[test]
fn digest_mismatch_red_case_refuses_commit() {
    let (store, spool) = rig("digest-red");
    let bytes = fixture(100_000);
    let id = begin_fixture(&store, &spool, &bytes, 100);
    for offset in (0..bytes.len()).step_by(ATTACHMENT_CHUNK_BYTES as usize) {
        let mut chunked = bytes.clone();
        if offset == 0 {
            chunked[0] ^= 0xff;
        }
        append_chunk(&store, &spool, &id, &chunked, offset, 101);
    }
    let error = dispatch_at(
        "attachment.commit",
        json!({ "attachment_id": id }),
        &store,
        &spool,
        102,
        None,
    )
    .unwrap_err();
    assert_eq!(error.code, "attachment_digest_mismatch");

    // The same declaration goes on with the same upload, now without the wrong bytes.
    assert_eq!(begin_fixture(&store, &spool, &bytes, 103), id);
    let call = |method| {
        dispatch_at(
            method,
            json!({ "attachment_id": id }),
            &store,
            &spool,
            104,
            None,
        )
        .unwrap()
    };
    assert_eq!(call("attachment.status")["landed_offsets"], json!([]));
    for offset in (0..bytes.len()).step_by(ATTACHMENT_CHUNK_BYTES as usize) {
        append_chunk(&store, &spool, &id, &bytes, offset, 104);
    }
    assert_eq!(call("attachment.commit")["committed"], true);
}

#[test]
fn commit_with_gap_red_case_names_exact_missing_offsets() {
    let (store, spool) = rig("gap-red");
    let bytes = fixture(150_000);
    let id = begin_fixture(&store, &spool, &bytes, 100);
    append_chunk(&store, &spool, &id, &bytes, 0, 101);
    append_chunk(
        &store,
        &spool,
        &id,
        &bytes,
        ATTACHMENT_CHUNK_BYTES as usize * 2,
        101,
    );
    let result = dispatch_at(
        "attachment.commit",
        json!({ "attachment_id": id }),
        &store,
        &spool,
        102,
        None,
    )
    .unwrap();
    assert_eq!(result["committed"], false);
    assert_eq!(result["code"], "attachment_incomplete");
    assert_eq!(
        result["missing_offsets"],
        json!([ATTACHMENT_CHUNK_BYTES, ATTACHMENT_CHUNK_BYTES * 3])
    );
    assert_eq!(result["next_offset"], ATTACHMENT_CHUNK_BYTES);
}

#[test]
fn expired_resume_red_case_is_honest_and_append_refuses() {
    let (store, spool) = rig("expired-red");
    let bytes = fixture(60_000);
    let id = begin_fixture(&store, &spool, &bytes, 100);
    append_chunk(&store, &spool, &id, &bytes, 0, 101);
    let expired_now = 100 + STAGING_TTL_MS;
    let status = dispatch_at(
        "attachment.status",
        json!({ "attachment_id": id }),
        &store,
        &spool,
        expired_now,
        None,
    )
    .unwrap();
    assert_eq!(
        status,
        json!({
            "landed_offsets": [],
            "next_offset": 0,
            "state": "expired",
        })
    );
    let error = dispatch_at(
        "attachment.append",
        json!({
            "attachment_id": id,
            "offset": ATTACHMENT_CHUNK_BYTES,
            "bytes_b64": base64::engine::general_purpose::STANDARD
                .encode(&bytes[ATTACHMENT_CHUNK_BYTES as usize..]),
        }),
        &store,
        &spool,
        expired_now,
        None,
    )
    .unwrap_err();
    assert_eq!(error.code, "attachment_expired");
}

#[test]
fn oversize_red_case_refuses_before_row_or_spool_exists() {
    let (store, spool) = rig("oversize-red");
    let error = dispatch_at(
        "attachment.begin",
        json!({ "sha256": "a".repeat(64), "size": 101, "mime": "image/png" }),
        &store,
        &spool,
        100,
        Some(100),
    )
    .unwrap_err();
    assert_eq!(error.code, "attachment_too_large");
    assert!(!spool.exists());
    assert!(store.attachment_upload("att_never").unwrap().is_none());
}

fn committed_fixture(store: &AlfonsoCoreStore, spool: &Path, bytes: &[u8], now: i64) -> String {
    let id = begin_fixture(store, spool, bytes, now);
    for offset in (0..bytes.len()).step_by(ATTACHMENT_CHUNK_BYTES as usize) {
        append_chunk(store, spool, &id, bytes, offset, now + 1);
    }
    dispatch_at(
        "attachment.commit",
        json!({ "attachment_id": id }),
        store,
        spool,
        now + 2,
        None,
    )
    .unwrap();
    id
}

#[test]
fn missing_committed_attachment_refuses_typed_with_staging_timestamps() {
    let (store, spool) = rig("missing-before-enqueue");
    let id = committed_fixture(&store, &spool, &fixture(128), 1_000);
    std::fs::remove_file(spool.join(&id)).unwrap();

    let component = shared_attachments();
    let error = component
        .pin_committed_attachment_for_delivery_at(&store, &id, &spool)
        .unwrap_err();
    assert_eq!(error.code, "attachment_missing");
    assert!(error.message.contains(&id), "{}", error.message);
    assert!(
        error.message.contains("committed_at=1002"),
        "{}",
        error.message
    );
    assert!(error.message.contains("expires_at="), "{}", error.message);
    assert!(!spool.join("delivery-pinned").join(&id).exists());
}

#[test]
fn attachment_gc_stops_at_its_finite_work_item_budget() {
    let (store, spool) = rig("gc-budget");
    let first_id = committed_fixture(&store, &spool, &fixture(128), 1_000);
    let second_id = committed_fixture(&store, &spool, &fixture(129), 1_100);
    let component = shared_attachments();
    let report = run_gc_at(
        &component,
        &store,
        &spool,
        1_102 + UNENQUEUED_COMMITTED_RETENTION_MS,
        RecoveryBudget::new(NonZeroUsize::new(1).unwrap()),
    )
    .unwrap();

    assert_eq!(report.processed, 1);
    assert!(report.more_work);
    assert_eq!(
        [spool.join(first_id), spool.join(second_id)]
            .iter()
            .filter(|path| path.exists())
            .count(),
        1,
        "one finite recovery page must leave one attachment-owned row for the next pass"
    );
}

#[test]
fn accepted_attachment_pin_survives_gc_that_reaps_unaccepted_sibling() {
    let (store, spool) = rig("delivery-pin-gc");
    let pinned_id = committed_fixture(&store, &spool, &fixture(128), 1_000);
    let sibling_id = committed_fixture(&store, &spool, &fixture(129), 1_100);
    let component = shared_attachments();
    component
        .pin_committed_attachment_for_delivery_at(&store, &pinned_id, &spool)
        .unwrap();

    let gc_now = 1_102 + UNENQUEUED_COMMITTED_RETENTION_MS;
    run_gc_at(
        &component,
        &store,
        &spool,
        gc_now,
        RecoveryBudget::new(NonZeroUsize::new(2).unwrap()),
    )
    .unwrap();

    assert!(
        spool.join("delivery-pinned").join(&pinned_id).exists(),
        "the delivery pin is outside staging GC"
    );
    assert!(
        !spool.join(&pinned_id).exists(),
        "staging names may be reaped"
    );
    assert!(
        !spool.join(&sibling_id).exists(),
        "unaccepted sibling is reaped"
    );
}

/// One candidate whose reap fails must not end the pass, use up the budget, or
/// skip the prune. Seventy rows that can never be reaped (a directory sits where
/// each spool file should be, so unlinking it always fails) are ordered ahead of
/// one collectable row, more than the default budget of 64.
#[test]
fn gc_steps_past_always_failing_candidates_and_still_prunes() {
    use prefrontal_core_store::CreateAttachmentUpload;

    let (store, spool) = rig("gc-failing-candidates");
    std::fs::create_dir_all(&spool).unwrap();
    let staging = |created_at: i64| {
        store
            .create_attachment_upload(&CreateAttachmentUpload {
                sha256: "a".repeat(64),
                size: 10,
                mime: "application/pdf".into(),
                chunk_bytes: ATTACHMENT_CHUNK_BYTES,
                created_at,
                expires_at: 20,
            })
            .unwrap()
            .attachment_id
    };
    let failing: Vec<String> = (0..70)
        .map(|_| {
            let id = staging(10);
            std::fs::create_dir(spool.join(&id)).unwrap();
            id
        })
        .collect();
    let collectable = staging(11);
    std::fs::write(spool.join(&collectable), b"bytes").unwrap();
    let old_expired = staging(5);
    store.mark_attachment_expired(&old_expired, 5).unwrap();

    let report = run_gc_at(
        &shared_attachments(),
        &store,
        &spool,
        EXPIRED_ROW_RETENTION_MS + 100,
        RecoveryBudget::new(NonZeroUsize::new(64).unwrap()),
    )
    .unwrap();

    assert_eq!(report.failed, 70, "every failing row is tried and counted");
    assert_eq!(report.processed, 1, "failures do not count as processed");
    assert!(!report.more_work);
    assert!(
        !spool.join(&collectable).exists(),
        "the row behind the failures is collected"
    );
    assert_eq!(
        store
            .attachment_upload(&collectable)
            .unwrap()
            .unwrap()
            .state,
        "expired"
    );
    assert!(
        store.attachment_upload(&old_expired).unwrap().is_none(),
        "the prune still runs in the same pass"
    );
    for id in &failing {
        assert_eq!(
            store.attachment_upload(id).unwrap().unwrap().state,
            "staging"
        );
    }
    let _ = std::fs::remove_dir_all(spool.parent().unwrap());
}

/// The delivery pin is the host's copy of the bytes, so it is kept while its
/// upload is live and for the expired-row retention after the upload expires,
/// then released by the same GC that prunes the row.
#[test]
fn gc_releases_delivery_pin_after_its_upload_expires_past_retention() {
    let (store, spool) = rig("delivery-pin-release");
    let id = committed_fixture(&store, &spool, &fixture(128), 1_000);
    let component = shared_attachments();
    component
        .pin_committed_attachment_for_delivery_at(&store, &id, &spool)
        .unwrap();
    let pin = spool.join("delivery-pinned").join(&id);
    let budget = RecoveryBudget::new(NonZeroUsize::new(64).unwrap());

    let expired_at = 1_002 + UNENQUEUED_COMMITTED_RETENTION_MS;
    run_gc_at(&component, &store, &spool, expired_at, budget).unwrap();
    assert_eq!(
        store.attachment_upload(&id).unwrap().unwrap().state,
        "expired"
    );
    assert!(pin.exists(), "a just-expired upload keeps its pin");

    run_gc_at(
        &component,
        &store,
        &spool,
        expired_at + EXPIRED_ROW_RETENTION_MS - 1,
        budget,
    )
    .unwrap();
    assert!(
        pin.exists(),
        "the pin outlives the upload for the retention"
    );

    let report = run_gc_at(
        &component,
        &store,
        &spool,
        expired_at + EXPIRED_ROW_RETENTION_MS,
        budget,
    )
    .unwrap();
    assert!(!pin.exists(), "the pin is released after the retention");
    assert_eq!(report.processed, 1);
    assert!(store.attachment_upload(&id).unwrap().is_none());
    let _ = std::fs::remove_dir_all(spool.parent().unwrap());
}

#[test]
fn gc_rechecks_delivery_pins_once_under_all_locks_and_keeps_a_new_reference() {
    use crate::attachments::{Attachments, AttachmentsStore};
    use prefrontal_core_store::{AttachmentUploadRecord, CreateAttachmentUpload};
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct PinRace<'a> {
        store: &'a AlfonsoCoreStore,
        db: PathBuf,
        attachments: &'a Attachments,
        kept: &'a str,
        checks: AtomicUsize,
    }

    impl AttachmentsStore for PinRace<'_> {
        fn attachment_max_bytes_config(&self) -> Result<Option<String>, String> {
            unreachable!()
        }
        fn begin_attachment_upload(
            &self,
            _: &CreateAttachmentUpload,
        ) -> Result<(AttachmentUploadRecord, bool), String> {
            unreachable!()
        }
        fn delete_attachment_upload(&self, _: &str) -> Result<(), String> {
            unreachable!()
        }
        fn attachment_upload(&self, _: &str) -> Result<Option<AttachmentUploadRecord>, String> {
            unreachable!()
        }
        fn record_attachment_offset(&self, _: &str, _: i64) -> Result<Vec<i64>, String> {
            unreachable!()
        }
        fn forget_attachment_offsets(&self, _: &str) -> Result<(), String> {
            unreachable!()
        }
        fn mark_attachment_committed(&self, _: &str, _: i64) -> Result<(), String> {
            unreachable!()
        }
        fn mark_attachment_expired(&self, _: &str, _: i64) -> Result<(), String> {
            unreachable!()
        }
        fn attachment_is_reapable(&self, _: &str, _: i64, _: i64) -> Result<bool, String> {
            unreachable!()
        }
        fn attachment_reap_candidates(
            &self,
            _: i64,
            _: i64,
            _: Option<(i64, &str)>,
            _: usize,
        ) -> Result<Vec<AttachmentUploadRecord>, String> {
            Ok(Vec::new())
        }
        fn prune_expired_attachments(&self, _: i64) -> Result<usize, String> {
            Ok(0)
        }

        fn releasable_attachment_pins(
            &self,
            ids: &[String],
            cutoff: i64,
        ) -> Result<Vec<String>, String> {
            let selected = AttachmentsStore::releasable_attachment_pins(self.store, ids, cutoff)?;
            assert_eq!(selected.len(), 3);
            rusqlite::Connection::open(&self.db).unwrap().execute(
                "INSERT INTO effect_intent (effect_id,effect_type,owner_provider,intent_epoch,payload_json,status,created_at)
                 VALUES ('holds-pin','prompt','provider',1,?1,'pending',1)",
                [json!({"parts":[{"attachment_id":self.kept}]}).to_string()],
            ).unwrap();
            Ok(selected)
        }

        fn attachment_pins_releasable_now(
            &self,
            ids: &[String],
            cutoff: i64,
        ) -> Result<Vec<String>, String> {
            self.checks.fetch_add(1, Ordering::SeqCst);
            assert_eq!(ids.len(), 3);
            assert!(ids.iter().all(|id| self.attachments.has_upload_lock(id)));
            AttachmentsStore::attachment_pins_releasable_now(self.store, ids, cutoff)
        }
    }

    let (store, spool) = rig("pin-recheck-race");
    let pins = spool.join("delivery-pinned");
    std::fs::create_dir_all(&pins).unwrap();
    let ids = [
        "att_000000000000000a",
        "att_000000000000000b",
        "att_000000000000000c",
    ];
    for id in ids {
        std::fs::write(pins.join(id), b"delivery bytes").unwrap();
    }
    let attachments = Attachments::default();
    let seam = PinRace {
        store: &store,
        db: spool.parent().unwrap().join("store.sqlite"),
        attachments: &attachments,
        kept: ids[1],
        checks: AtomicUsize::new(0),
    };
    let report = run_gc_at(
        &attachments,
        &seam,
        &spool,
        EXPIRED_ROW_RETENTION_MS + 100,
        RecoveryBudget::new(NonZeroUsize::new(64).unwrap()),
    )
    .unwrap();
    assert_eq!(seam.checks.load(Ordering::SeqCst), 1);
    assert_eq!(
        report.processed, 3,
        "a rechecked pin that no longer qualifies still spends budget"
    );
    assert!(
        pins.join(ids[1]).exists(),
        "an intent added after selection protects the pin"
    );
    assert!(!pins.join(ids[0]).exists() && !pins.join(ids[2]).exists());
    let _ = std::fs::remove_dir_all(spool.parent().unwrap());
}

#[cfg(test)]
mod framing_fit {
    use crate::attachments::ATTACHMENT_CHUNK_BYTES;

    /// The Noise transport frames one management call into a single record whose
    /// length field is u16, so the base64-encoded chunk plus the call envelope must
    /// stay under 65,535 bytes. Pin the relationship, not today's numbers: if the
    /// chunk constant grows past what the ceiling can frame, this fails before a
    /// live phone call does.
    #[test]
    fn encoded_chunk_plus_envelope_headroom_fits_one_noise_record() {
        const NOISE_RECORD_MAX: i64 = 65_535;
        const ENVELOPE_HEADROOM: i64 = 2_048;
        let encoded = (ATTACHMENT_CHUNK_BYTES + 2) / 3 * 4;
        assert!(
            encoded + ENVELOPE_HEADROOM <= NOISE_RECORD_MAX,
            "base64({ATTACHMENT_CHUNK_BYTES}) = {encoded} leaves less than \
             {ENVELOPE_HEADROOM} bytes of envelope headroom under {NOISE_RECORD_MAX}"
        );
        assert_eq!(
            ATTACHMENT_CHUNK_BYTES % 3,
            0,
            "chunk size must be a multiple of 3 so base64 encoding wastes no padding"
        );
    }
}

#[cfg(test)]
mod resume {
    use crate::attachments::commands::dispatch_at;
    use crate::attachments::commands::STAGING_TTL_MS;
    use crate::attachments::ATTACHMENT_CHUNK_BYTES;
    use base64::Engine;
    use prefrontal_core_store::AlfonsoCoreStore;
    use serde_json::json;
    use sha2::Digest;
    use sha2::Sha256;

    fn rig2(tag: &str) -> (AlfonsoCoreStore, std::path::PathBuf) {
        // nanos: cross-run uniqueness under pid reuse
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .subsec_nanos();
        let base = prefrontal_test_support::scratch_root().join(format!(
            "prefrontal-attachment-resume-{tag}-{}-{nanos}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&base);
        std::fs::create_dir_all(&base).unwrap();
        let store =
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                prefrontal_core::MODULE_ID,
                base.join("store.sqlite").to_string_lossy(),
            ))
            .unwrap();
        (store, base.join("attachments"))
    }

    fn sha_of(bytes: &[u8]) -> String {
        Sha256::digest(bytes)
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect()
    }

    #[test]
    fn second_begin_for_same_digest_returns_the_same_id_with_landed_map_intact() {
        let (store, spool) = rig2("same");
        let bytes = vec![7u8; 100_000];
        let sha = sha_of(&bytes);
        let first = dispatch_at(
            "attachment.begin",
            json!({"sha256": sha, "size": 100_000, "mime": "image/png"}),
            &store,
            &spool,
            100,
            None,
        )
        .unwrap();
        let id = first["attachment_id"].as_str().unwrap().to_string();
        // land one chunk, then "retry" begin
        let chunk = &bytes[..ATTACHMENT_CHUNK_BYTES as usize];
        dispatch_at(
            "attachment.append",
            json!({"attachment_id": id, "offset": 0,
                   "bytes_b64": base64::engine::general_purpose::STANDARD.encode(chunk)}),
            &store,
            &spool,
            101,
            None,
        )
        .unwrap();
        let second = dispatch_at(
            "attachment.begin",
            json!({"sha256": sha, "size": 100_000, "mime": "image/png"}),
            &store,
            &spool,
            102,
            None,
        )
        .unwrap();
        assert_eq!(second["attachment_id"].as_str().unwrap(), id);
        assert_eq!(second["resumed"], true);
        // the resumed id reports the landed chunk, which is what makes client resume fire
        let status = dispatch_at(
            "attachment.status",
            json!({"attachment_id": id}),
            &store,
            &spool,
            103,
            None,
        )
        .unwrap();
        assert_eq!(status["landed_offsets"], json!([0]));
    }

    #[test]
    fn same_digest_different_size_refuses_rather_than_adopting() {
        let (store, spool) = rig2("size");
        let bytes = vec![9u8; 60_000];
        let sha = sha_of(&bytes);
        dispatch_at(
            "attachment.begin",
            json!({"sha256": sha, "size": 60_000, "mime": "image/png"}),
            &store,
            &spool,
            100,
            None,
        )
        .unwrap();
        let err = dispatch_at(
            "attachment.begin",
            json!({"sha256": sha, "size": 61_000, "mime": "image/png"}),
            &store,
            &spool,
            101,
            None,
        )
        .unwrap_err();
        assert!(err.message.contains("different size"), "{}", err.message);
    }

    #[test]
    fn committed_and_expired_rows_never_resume() {
        let (store, spool) = rig2("sealed");
        let bytes = vec![3u8; 10_000];
        let sha = sha_of(&bytes);
        let first = dispatch_at(
            "attachment.begin",
            json!({"sha256": sha, "size": 10_000, "mime": "image/png"}),
            &store,
            &spool,
            100,
            None,
        )
        .unwrap();
        let id = first["attachment_id"].as_str().unwrap().to_string();
        dispatch_at(
            "attachment.append",
            json!({"attachment_id": id, "offset": 0,
                   "bytes_b64": base64::engine::general_purpose::STANDARD.encode(&bytes)}),
            &store,
            &spool,
            101,
            None,
        )
        .unwrap();
        dispatch_at(
            "attachment.commit",
            json!({"attachment_id": id}),
            &store,
            &spool,
            102,
            None,
        )
        .unwrap();
        // committed: a new begin mints a NEW id (sealed bytes get their own GC schedule)
        let renewed = dispatch_at(
            "attachment.begin",
            json!({"sha256": sha, "size": 10_000, "mime": "image/png"}),
            &store,
            &spool,
            103,
            None,
        )
        .unwrap();
        assert_ne!(renewed["attachment_id"].as_str().unwrap(), id);
        assert!(renewed.get("resumed").is_none());
        // expired: past the TTL the second row does not resume either
        let expired_now = 103 + STAGING_TTL_MS + 1;
        let fresh = dispatch_at(
            "attachment.begin",
            json!({"sha256": sha, "size": 10_000, "mime": "image/png"}),
            &store,
            &spool,
            expired_now,
            None,
        )
        .unwrap();
        assert_ne!(fresh["attachment_id"], renewed["attachment_id"]);
    }

    #[test]
    fn resume_keeps_the_original_deadline() {
        let (store, spool) = rig2("deadline");
        let bytes = vec![5u8; 10_000];
        let sha = sha_of(&bytes);
        let first = dispatch_at(
            "attachment.begin",
            json!({"sha256": sha, "size": 10_000, "mime": "image/png"}),
            &store,
            &spool,
            100,
            None,
        )
        .unwrap();
        let later = dispatch_at(
            "attachment.begin",
            json!({"sha256": sha, "size": 10_000, "mime": "image/png"}),
            &store,
            &spool,
            50_000,
            None,
        )
        .unwrap();
        assert_eq!(later["expires_at"], first["expires_at"]);
    }
}

/// The staging row commits before the spool file is created. A process death in
/// that window left a durable row with no file; every later begin adopted it and
/// answered resumed, and every append then failed on the missing file until the
/// 24-hour expiry. The boundary is reproduced exactly: the store
/// call that begin makes, with nothing after it. The control is a row whose
/// spool already holds an acknowledged chunk, which begin must leave alone.
#[test]
fn a_begin_interrupted_before_its_spool_exists_is_finished_by_the_retry() {
    use crate::attachments::AttachmentsStore;
    use prefrontal_core_store::CreateAttachmentUpload;

    let (store, spool) = rig("interrupted-birth");
    let bytes = b"abc";
    let now = 1_000;
    // The persisted half of begin, then the process is gone.
    let (orphan, adopted) = AttachmentsStore::begin_attachment_upload(
        &store,
        &CreateAttachmentUpload {
            sha256: digest(bytes),
            size: bytes.len() as i64,
            mime: "text/plain".to_string(),
            chunk_bytes: ATTACHMENT_CHUNK_BYTES,
            created_at: now,
            expires_at: now + STAGING_TTL_MS,
        },
    )
    .unwrap();
    assert!(!adopted);
    assert!(!crate::attachments::commands::spool_file(&spool, &orphan.attachment_id).exists());

    // The retry adopts the row and must leave it usable.
    let retried = begin_fixture(&store, &spool, bytes, now + 1);
    assert_eq!(retried, orphan.attachment_id);
    assert!(crate::attachments::commands::spool_file(&spool, &retried).exists());
    let appended = append_chunk(&store, &spool, &retried, bytes, 0, now + 2);
    assert_eq!(appended["landed_count"], json!(1), "{appended}");
    let committed = dispatch_at(
        "attachment.commit",
        json!({ "attachment_id": retried }),
        &store,
        &spool,
        now + 3,
        None,
    )
    .unwrap();
    assert_eq!(committed["committed"], json!(true), "{committed}");

    // Control: an upload with an acknowledged chunk is not re-created by a retry.
    let more = vec![7u8; ATTACHMENT_CHUNK_BYTES as usize + 1];
    let live = begin_fixture(&store, &spool, &more, now + 10);
    append_chunk(&store, &spool, &live, &more, 0, now + 11);
    let before = std::fs::metadata(crate::attachments::commands::spool_file(&spool, &live))
        .unwrap()
        .modified()
        .unwrap();
    let again = begin_fixture(&store, &spool, &more, now + 12);
    assert_eq!(again, live);
    let after = std::fs::metadata(crate::attachments::commands::spool_file(&spool, &live))
        .unwrap()
        .modified()
        .unwrap();
    assert_eq!(
        before, after,
        "an upload with landed chunks keeps its spool"
    );
}

/// Two begins for the same bytes can straddle the gap between the store commit
/// and the spool create: A mints the row and pauses, B adopts it and finishes
/// the birth, A resumes. A's exclusive create then failed and A deleted the row
/// B had just been told it could resume. A's continuation now
/// accepts the file B created; the row and the spool both survive, and B's
/// upload appends and commits.
#[test]
fn a_minter_resuming_after_an_adopter_finished_the_birth_keeps_the_upload() {
    use crate::attachments::AttachmentsStore;
    use prefrontal_core_store::CreateAttachmentUpload;

    let (store, spool) = rig("minter-adopter-race");
    let bytes = b"abc";
    let now = 1_000;
    // A: the store half, then the pause.
    let (minted, adopted) = AttachmentsStore::begin_attachment_upload(
        &store,
        &CreateAttachmentUpload {
            sha256: digest(bytes),
            size: bytes.len() as i64,
            mime: "text/plain".to_string(),
            chunk_bytes: ATTACHMENT_CHUNK_BYTES,
            created_at: now,
            expires_at: now + STAGING_TTL_MS,
        },
    )
    .unwrap();
    assert!(!adopted);

    // B: a whole begin, which adopts and finishes the birth.
    let resumed = begin_fixture(&store, &spool, bytes, now + 1);
    assert_eq!(resumed, minted.attachment_id);
    assert!(crate::attachments::commands::spool_file(&spool, &resumed).exists());

    // A resumes its continuation as the minter.
    let component = state::shared_attachments();
    let reply = crate::attachments::commands::finish_begin(
        &component,
        &store,
        &spool,
        minted.clone(),
        false,
        bytes.len() as i64,
        2 * 1024 * 1024,
    )
    .expect("the minter accepts the adopter's finished birth");
    assert_eq!(reply["attachment_id"], json!(minted.attachment_id));

    // B's upload is intact: row present, spool present, append and commit work.
    let appended = append_chunk(&store, &spool, &resumed, bytes, 0, now + 2);
    assert_eq!(appended["landed_count"], json!(1), "{appended}");
    let committed = dispatch_at(
        "attachment.commit",
        json!({ "attachment_id": resumed }),
        &store,
        &spool,
        now + 3,
        None,
    )
    .unwrap();
    assert_eq!(committed["committed"], json!(true), "{committed}");
}

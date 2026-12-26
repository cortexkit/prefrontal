//! Best-effort source-file refreshes for owner writes on open asks.

use std::fs::File;
use std::io::Read;
use std::path::Path;

use prefrontal_core::ask::store::AskStore;
use prefrontal_core_store::{
    reviews::ReviewRecord, AlfonsoCoreStore, ArtifactKind, ArtifactRecord,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::artifacts_v2::{self, ArtifactCaller, ArtifactOpError, CopyFailure, PrivateCopy};

pub(crate) enum SourceReadError {
    Unavailable(String),
    OverLimit { known_length: Option<u64> },
}

impl SourceReadError {
    fn proves_change_from(&self, old_length: Option<i64>, max_bytes: u64) -> bool {
        let Some(old_length) = old_length.and_then(|length| u64::try_from(length).ok()) else {
            return false;
        };
        match self {
            Self::Unavailable(_) => false,
            Self::OverLimit { known_length } => {
                // A capped read proves only that the file is longer than the cap.
                known_length.map_or(old_length <= max_bytes, |length| length != old_length)
            }
        }
    }

    fn into_reason(self) -> String {
        match self {
            Self::Unavailable(reason) => reason,
            Self::OverLimit { .. } => {
                "it is larger than the artifact size limit (artifacts.max_mb)".into()
            }
        }
    }
}

pub(crate) fn open_source(path: &str) -> Result<File, SourceReadError> {
    if !std::fs::metadata(path).map_err(read_error)?.is_file() {
        return Err(SourceReadError::Unavailable(
            "it is not a regular file".into(),
        ));
    }
    let mut options = std::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NONBLOCK);
    }
    let file = options.open(path).map_err(read_error)?;
    if !file.metadata().map_err(read_error)?.is_file() {
        return Err(SourceReadError::Unavailable(
            "it is not a regular file".into(),
        ));
    }
    Ok(file)
}

/// The SHA-256 and the length of the source as it is now, without keeping its bytes.
fn source_version(path: &str, max_bytes: u64) -> Result<(String, u64), SourceReadError> {
    let file = open_source(path)?;
    let length = file.metadata().map_err(read_error)?.len();
    if length > max_bytes {
        return Err(SourceReadError::OverLimit {
            known_length: Some(length),
        });
    }
    let mut source = file.take(max_bytes + 1);
    let mut hash = Sha256::new();
    let mut length = 0;
    let mut buffer = [0_u8; 64 * 1024];
    loop {
        let count = source.read(&mut buffer).map_err(read_error)?;
        if count == 0 {
            break;
        }
        hash.update(&buffer[..count]);
        length += count as u64;
    }
    if length > max_bytes {
        return Err(SourceReadError::OverLimit { known_length: None });
    }
    Ok((format!("{:x}", hash.finalize()), length))
}

fn copy_source(path: &str, max_bytes: u64) -> Result<PrivateCopy, SourceReadError> {
    PrivateCopy::of_file(&open_source(path)?, max_bytes).map_err(|failure| match failure {
        CopyFailure::Source(error) => read_error(error),
        CopyFailure::TooLarge { known_length } => SourceReadError::OverLimit { known_length },
        CopyFailure::Store(error) => SourceReadError::Unavailable(error.message),
    })
}

fn read_error(error: std::io::Error) -> SourceReadError {
    let reason = if error.kind() == std::io::ErrorKind::NotFound {
        "the file is missing".into()
    } else {
        format!("core can't read it: {error}")
    };
    SourceReadError::Unavailable(reason)
}

#[cfg(test)]
thread_local! {
    static AFTER_READ: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
}

/// `skip` contains copies explicitly attached by the write itself. The caller
/// supplies the same artifact authorization context used when attaching a path.
pub fn refresh(
    store: &AlfonsoCoreStore,
    ask_id: &str,
    session: &str,
    caller: Result<ArtifactCaller, ArtifactOpError>,
    skip: &[String],
    now: i64,
) -> Vec<Value> {
    refresh_with_failure_notes(store, ask_id, session, caller, skip, now, FailureNotes::All)
}

pub enum FailureNotes {
    All,
    /// When an update leaves the attachments alone, a failure is relevant only
    /// if the source is known to differ from the saved copy.
    ChangedSourcesOnly,
}

struct RefreshSelection<'a> {
    skip: &'a [String],
    failure_notes: FailureNotes,
}

pub(crate) struct PreparedReviewAttachment {
    pub(crate) previous: String,
    pub(crate) artifact: String,
    fresh: bool,
}

impl PreparedReviewAttachment {
    pub(crate) fn release(&self, store: &AlfonsoCoreStore) {
        if self.fresh {
            let _ = store.release_unattached_artifact(&self.artifact);
        }
    }
}

pub(crate) fn prepare_review_attachment(
    store: &AlfonsoCoreStore,
    review: &ReviewRecord,
    version: &str,
    caller: &ArtifactCaller,
) -> (Option<PreparedReviewAttachment>, Vec<Value>) {
    let Some(ask_id) = review.attachment_ask_id() else {
        return (None, Vec::new());
    };
    let (Ok(Some(ask)), Ok(Some(artifact))) =
        (store.get(ask_id), store.review_current_ask_artifact(review))
    else {
        return (None, Vec::new());
    };
    if ask.answered_at.is_some()
        || ask.canceled_at.is_some()
        || ask.auto_proceeded_at.is_some()
        || ask.consumed_at.is_some()
    {
        return (None, Vec::new());
    }
    let Ok(Some(record)) = store.artifact(&artifact) else {
        return (None, Vec::new());
    };
    let Some(path) = record
        .source_path
        .as_deref()
        .filter(|_| record.kind == ArtifactKind::File && record.sealed)
    else {
        return (None, Vec::new());
    };
    let outcome = (|| -> Result<Option<(PreparedReviewAttachment, u64)>, String> {
        artifacts_v2::authorized_artifact(store, &artifact, caller)
            .map_err(|error| format!("core can't read it: {}", error.message))?;
        let max_bytes = artifacts_v2::load_max_bytes(store).map_err(|error| error.message)? as u64;
        let source = copy_source(path, max_bytes).map_err(SourceReadError::into_reason)?;
        if source.sha256() != version
            || artifacts_v2::sealed_sha256_cached(store, &record).map_err(|error| error.message)?
                == version
        {
            return Ok(None);
        }
        let size = source.byte_count();
        let (copy, fresh) = attach_copy(store, caller, &record, source)?;
        let prepared = PreparedReviewAttachment {
            previous: artifact,
            artifact: copy,
            fresh,
        };
        after_read();
        if let Err(reason) = check_source(path, max_bytes, version) {
            prepared.release(store);
            return Err(reason);
        }
        Ok(Some((prepared, size)))
    })();
    match outcome {
        Ok(Some((prepared, size))) => (
            Some(prepared),
            vec![refresh_report(&record, path, Ok(size))],
        ),
        Ok(None) => (None, Vec::new()),
        Err(reason) => (None, vec![refresh_report(&record, path, Err(reason))]),
    }
}

pub fn refresh_with_failure_notes(
    store: &AlfonsoCoreStore,
    ask_id: &str,
    session: &str,
    caller: Result<ArtifactCaller, ArtifactOpError>,
    skip: &[String],
    now: i64,
    failure_notes: FailureNotes,
) -> Vec<Value> {
    refresh_selected(
        store,
        ask_id,
        session,
        caller,
        now,
        RefreshSelection {
            skip,
            failure_notes,
        },
    )
}

fn refresh_selected(
    store: &AlfonsoCoreStore,
    ask_id: &str,
    session: &str,
    caller: Result<ArtifactCaller, ArtifactOpError>,
    now: i64,
    selection: RefreshSelection<'_>,
) -> Vec<Value> {
    let RefreshSelection {
        skip,
        failure_notes,
    } = selection;
    let Ok(Some(ask)) = store.get(ask_id) else {
        return Vec::new();
    };
    if ask.asker_session_id != session
        || ask.answered_at.is_some()
        || ask.canceled_at.is_some()
        || ask.auto_proceeded_at.is_some()
        || ask.consumed_at.is_some()
    {
        return Vec::new();
    }
    let Ok(pointers) = store.ask_artifact_refresh_candidates(ask_id) else {
        return Vec::new();
    };
    let review = store.review_for_ask(ask_id);
    let explicit_paths: Vec<String> = skip
        .iter()
        .filter_map(|id| store.artifact(id).ok().flatten()?.source_path)
        .collect();
    let mut reports = Vec::new();
    for (index, pointer) in pointers {
        if skip.contains(&pointer.artifact_id) {
            continue;
        }
        let Some(path) = pointer.source_path.as_deref() else {
            continue;
        };
        // A new explicit copy has a different id from the current attachment.
        // Its source path still identifies the file the caller already read.
        if explicit_paths.iter().any(|explicit| explicit == path) {
            continue;
        }
        let Ok(Some(record)) = store.artifact(&pointer.artifact_id) else {
            continue;
        };
        if record.kind != ArtifactKind::File || !record.sealed {
            continue;
        }
        let mut source_changed = false;
        let outcome = (|| -> Result<Option<u64>, String> {
            let caller = caller
                .as_ref()
                .map_err(|error| format!("core can't read it: {}", error.message))?;
            artifacts_v2::authorized_artifact(store, &record.artifact_id, caller)
                .map_err(|error| format!("core can't read it: {}", error.message))?;
            let max_bytes =
                artifacts_v2::load_max_bytes(store).map_err(|error| error.message)? as u64;
            let (version, length) = source_version(path, max_bytes).map_err(|error| {
                source_changed = error.proves_change_from(record.byte_count, max_bytes);
                error.into_reason()
            })?;
            source_changed = record.byte_count.is_some_and(|size| size != length as i64);
            let old_version = artifacts_v2::sealed_sha256_cached(store, &record)
                .map_err(|error| error.message)?;
            if version == old_version {
                return Ok(None);
            }
            source_changed = true;
            // Copied only now: most writes on an ask find its files unchanged.
            let source = copy_source(path, max_bytes).map_err(SourceReadError::into_reason)?;
            let version = source.sha256().to_owned();
            if version == old_version {
                return Ok(None);
            }
            let size = source.byte_count();
            after_read();
            let subject_review = review
                .as_ref()
                .map_err(|error| error.to_string())?
                .as_ref()
                .filter(|_| index == 0);
            let (round, artifact, fresh_copy) = if let Some(review) = subject_review {
                if review.agent_id != caller.agent_id {
                    return Err("core can't read it: the review belongs to another agent".into());
                }
                // Only the review of a file keeps the bytes itself.
                let bytes = if review.subject_kind == "file" {
                    let mut bytes = Vec::new();
                    source
                        .reader()
                        .and_then(|mut copy| copy.read_to_end(&mut bytes))
                        .map_err(|error| error.to_string())?;
                    Some(bytes)
                } else {
                    None
                };
                let (round, artifact) = crate::reviews::tool::prepare_round(
                    store,
                    review,
                    &version,
                    now,
                    bytes.as_deref(),
                    caller,
                )
                .map_err(|error| error.message)?;
                (
                    Some(round),
                    artifact.ok_or("review subject unavailable")?,
                    false,
                )
            } else {
                let (artifact, fresh) = attach_copy(store, caller, &record, source)?;
                (None, artifact, fresh)
            };
            // A copy this call created and could not attach is unused; drop it.
            // A copy found by deduplication may belong to another write.
            let release_copy = || -> Result<(), String> {
                if fresh_copy {
                    store
                        .release_unattached_artifact(&artifact)
                        .map_err(|error| error.to_string())?;
                }
                Ok(())
            };
            // Both reads and hashes stay outside the store writer. Recheck
            // after preparing the immutable copy, just before the conditional store update.
            if let Err(reason) = check_source(path, max_bytes, &version) {
                if let Some(round) = &round {
                    store
                        .release_unused_review_snapshot(round.snapshot.as_ref())
                        .map_err(|error| error.to_string())?;
                }
                release_copy()?;
                return Err(reason);
            }
            if !store
                .refresh_ask_artifact(
                    ask_id,
                    session,
                    &record.artifact_id,
                    &artifact,
                    round.as_ref(),
                    now,
                )
                .map_err(|error| error.to_string())?
            {
                // Skip the refresh report for a copy already on the ask, even
                // if a parallel write attached it while this one was preparing it.
                if store
                    .ask_artifact_pointers(ask_id)
                    .map_err(|error| error.to_string())?
                    .iter()
                    .any(|pointer| pointer.artifact_id == artifact)
                {
                    return Ok(None);
                }
                release_copy()?;
                return Err(
                    "the attachment changed while core was refreshing it; write on the ask again to attach the file".into(),
                );
            }
            Ok(Some(size))
        })();
        let outcome = match outcome {
            Ok(None) => continue,
            Ok(Some(size)) => Ok(size),
            Err(_)
                if !source_changed && matches!(failure_notes, FailureNotes::ChangedSourcesOnly) =>
            {
                continue
            }
            Err(reason) => Err(reason),
        };
        reports.push(refresh_report(&record, path, outcome));
    }
    if !reports.is_empty() {
        crate::reviews::collect_snapshot_garbage(store);
    }
    reports
}

fn refresh_report(record: &ArtifactRecord, path: &str, outcome: Result<u64, String>) -> Value {
    let mut report = json!({"title": record.title, "path": path,
        "oldBytes": record.byte_count.unwrap_or(0), "refreshed": false});
    match outcome {
        Ok(size) => {
            report["refreshed"] = json!(true);
            report["newBytes"] = json!(size);
            report["message"] = json!("The file changed since it was attached, so core attached its current version. The user sees the new version; notes on the old one still count.");
        }
        Err(reason) => {
            report["reason"] = json!(reason);
            report["message"] = json!("Core couldn't attach the file's current version, so the ask keeps the earlier copy.");
        }
    }
    report
}

fn after_read() {
    #[cfg(test)]
    AFTER_READ.with(|hook| {
        if let Some(hook) = hook.borrow_mut().take() {
            hook();
        }
    });
}

fn check_source(path: &str, max_bytes: u64, version: &str) -> Result<(), String> {
    let (current, _) = source_version(path, max_bytes).map_err(SourceReadError::into_reason)?;
    if current == version {
        Ok(())
    } else {
        Err("the file changed again while core was attaching it; write on the ask again to attach the file".into())
    }
}

/// Store the new copy of `record`'s source. The flag says whether that made a new artifact.
fn attach_copy(
    store: &AlfonsoCoreStore,
    caller: &ArtifactCaller,
    record: &ArtifactRecord,
    copy: PrivateCopy,
) -> Result<(String, bool), String> {
    let source = record.source_path.as_deref().map(Path::new);
    let (created, existing) = copy
        .publish(store, caller, &record.title, &record.mime, source)
        .map_err(|error| error.message)?;
    Ok((created.artifact_id, !existing))
}

pub fn add_to_reply(reply: &mut Value, reports: Vec<Value>) {
    if !reports.is_empty() {
        reply["attachmentRefresh"] = json!(reports);
    }
}

pub fn render(reports: &Value) -> String {
    reports
        .as_array()
        .into_iter()
        .flatten()
        .map(|report| {
            let title = report["title"].as_str().unwrap_or_default();
            let path = report["path"].as_str().unwrap_or_default();
            let old = &report["oldBytes"];
            if report["refreshed"] == true {
                format!(
                    "\n{title} ({path}) changed since you attached it, so core attached its current version ({old} → {} bytes). The user sees the new version; their notes on the old one still count.",
                    report["newBytes"]
                )
            } else {
                format!(
                    "\n{title} ({path}) wasn't refreshed: {}. The ask keeps the copy you attached earlier ({old} bytes).",
                    report["reason"].as_str().unwrap_or_default()
                )
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::reviews::tests::Rig;
    use crate::reviews::tool::{self, ReviewToolRoute, ToolOutcome};
    use base64::Engine;

    fn sha256(bytes: &[u8]) -> String {
        format!("{:x}", Sha256::digest(bytes))
    }

    fn artifact_review_tool(
        rig: &Rig,
        arguments: Value,
        now: i64,
    ) -> Result<ToolOutcome, crate::reviews::ReviewError> {
        let owner = artifacts_v2::owner_from_session(&rig.store, Some("ses-a")).unwrap();
        tool::call(
            &rig.store,
            &ReviewToolRoute {
                session: "ses-a",
                directory: &rig.dir.path().to_string_lossy(),
                project_id: owner.project_id.as_deref(),
                worker_route: false,
                call_key: None,
            },
            &arguments,
            now,
            || "rv_req1".into(),
        )
    }

    fn attached_file(rig: &Rig, path: &Path, bytes: &[u8]) -> String {
        std::fs::write(path, bytes).unwrap();
        artifacts_v2::create_from_read_path(
            json!({"kind": "file", "title": path.file_name().unwrap().to_string_lossy(),
                "mime": "text/plain",
                "bytes_b64": base64::engine::general_purpose::STANDARD.encode(bytes)}),
            &rig.store,
            &artifacts_v2::owner_from_session(&rig.store, Some("ses-a")).unwrap(),
            path,
        )
        .unwrap()["artifact_id"]
            .as_str()
            .unwrap()
            .into()
    }

    fn open_artifact_review(rig: &Rig, ask: &str, artifact: &str, bytes: &[u8]) -> String {
        let opened = crate::reviews::create_artifact(
            &json!({"sendId": "open-artifact-review", "subject": {"kind": "artifact",
                "artifact": artifact, "sha256": sha256(bytes), "ask": ask},
                "notes": [{"kind": "comment", "text": "Please revise the draft."}]}),
            &rig.store,
            2,
            crate::reviews::ArtifactSubject {
                record: rig.store.artifact(artifact).unwrap().unwrap(),
                agent: "head-a".into(),
                source: json!({"ask": ask, "revision": 1, "title": "Draft"}),
            },
        )
        .unwrap();
        opened["review"]["id"].as_str().unwrap().into()
    }

    #[test]
    fn artifact_review_round_leaves_the_linked_file_review_and_evidence_alone() {
        let rig = Rig::new("round-names-one-review");
        let path = rig.dir.join("draft.md");
        let evidence_path = rig.dir.join("evidence.txt");
        let first = attached_file(&rig, &path, b"old draft");
        let evidence = attached_file(&rig, &evidence_path, b"evidence");
        let crate::reviews::tool::ToolOutcome::Request(request) = rig.tool("ses-a", json!({
            "action": "request", "text": "Ready?", "subject": {"kind": "file", "path": path},
        }), 1).unwrap() else { panic!("expected a review request") };
        let ask = request.review.ask_request_id.as_deref().unwrap();
        let input = serde_json::from_value(request.ask_params.clone()).unwrap();
        rig.store
            .record_with_attachments_and_artifacts(
                &input,
                &[],
                &[first.clone(), evidence.clone()],
                262144,
            )
            .unwrap();
        let linked = request.review.review_id.as_deref().unwrap();
        rig.store.review_create(&request.review).unwrap().unwrap();
        let before = rig.store.review_get(linked).unwrap().unwrap();
        let other_review = open_artifact_review(&rig, ask, &first, b"old draft");

        std::fs::write(&path, b"new draft").unwrap();
        std::fs::write(&evidence_path, b"new evidence").unwrap();
        let ToolOutcome::Done { value: result, .. } = artifact_review_tool(
            &rig,
            json!({"action": "round", "review": other_review,
            "version": sha256(b"new draft")}),
            3,
        )
        .unwrap() else {
            panic!("expected a completed round")
        };
        assert_eq!(result["round"], 2, "{result}");
        assert_eq!(rig.store.review_get(linked).unwrap().unwrap(), before);
        let pointers = rig.store.ask_artifact_pointers(ask).unwrap();
        assert_ne!(pointers[0].artifact_id, first);
        assert_eq!(pointers[1].artifact_id, evidence);
        assert_eq!(result["attachmentRefresh"].as_array().unwrap().len(), 1);
    }

    #[test]
    fn refused_artifact_review_round_adds_no_ask_revision() {
        let rig = Rig::new("round-attachment-cas");
        let path = rig.dir.join("draft.md");
        let first = attached_file(&rig, &path, b"old draft");
        let competing = attached_file(&rig, &path, b"reply draft");
        let ask = "ask-round-cas";
        let input = serde_json::from_value(json!({"requestID": ask, "recipientKind": "user",
            "askerSessionID": "ses-a", "question": "Ready?", "blocking": false}))
        .unwrap();
        rig.store
            .record_with_attachments_and_artifacts(&input, &[], &[first.clone()], 262144)
            .unwrap();
        let review = open_artifact_review(&rig, ask, &first, b"old draft");
        let before = rig.store.review_get(&review).unwrap().unwrap();
        std::fs::write(&path, b"round draft").unwrap();
        let store = rig.store.clone();
        let replacement = competing.clone();
        crate::reviews::tool::BEFORE_ROUND_WRITE.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move || {
                let current = &store.ask_artifact_pointers(ask).unwrap()[0].artifact_id;
                assert!(store
                    .refresh_ask_artifact(ask, "ses-a", current, &replacement, None, 3)
                    .unwrap());
            }));
        });
        let error = artifact_review_tool(
            &rig,
            json!({"action": "round", "review": review,
                "version": sha256(b"round draft")}),
            4,
        )
        .unwrap_err();
        let projection = rig
            .store
            .ask_wire_projection(&rig.store.get(ask).unwrap().unwrap())
            .unwrap();
        assert_eq!(
            projection["revision"], 2,
            "only the competing reply may advance the ask"
        );
        assert_eq!(projection["attachments"][0]["artifactId"], competing);
        assert_eq!(
            projection["attachments"][0]["earlier"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
        assert_eq!(rig.store.review_get(&review).unwrap().unwrap(), before);
        assert_eq!(error.code, "attachment_digest_mismatch");
    }

    #[test]
    fn refused_file_review_round_releases_its_new_attachment() {
        use prefrontal_core_store::{AskAttachment, ASK_ATTACHMENTS_MAX_BYTES};

        let rig = Rig::new("refused-file-review-round");
        let path = rig.dir.join("draft.md");
        let first = attached_file(&rig, &path, b"old draft");
        let ToolOutcome::Request(request) = rig.tool("ses-a", json!({
            "action": "request", "text": "Ready?", "subject": {"kind": "file", "path": path},
        }), 1).unwrap() else { panic!("expected a review request") };
        let ask = request.review.ask_request_id.as_deref().unwrap();
        let input = serde_json::from_value(request.ask_params.clone()).unwrap();
        rig.store
            .record_with_attachments_and_artifacts(
                &input,
                &[],
                &[first.clone()],
                ASK_ATTACHMENTS_MAX_BYTES,
            )
            .unwrap();
        rig.store.review_create(&request.review).unwrap().unwrap();
        let review = request.review.review_id.as_deref().unwrap();
        let before = rig.store.review_get(review).unwrap().unwrap();
        rig.store
            .append_ask_context_with_associations(
                ask,
                "More context",
                &[AskAttachment {
                    title: "context.txt".into(),
                    mime: "text/plain".into(),
                    content_b64: "YQ==".into(),
                    byte_count: 1,
                }],
                &[],
                ASK_ATTACHMENTS_MAX_BYTES,
                2,
                &prefrontal_core_store::CountdownClock::PLAIN,
            )
            .unwrap();
        let artifact_count = || {
            rig.store
                .list_artifacts_for_agent("head-a", None)
                .unwrap()
                .len()
        };
        let count = artifact_count();

        std::fs::write(&path, b"new draft").unwrap();
        let error = artifact_review_tool(
            &rig,
            json!({"action": "round", "review": review, "version": sha256(b"new draft")}),
            3,
        )
        .unwrap_err();
        assert!(
            error.message.contains("a new round can't replace it"),
            "{error:?}"
        );
        assert_eq!(rig.store.review_get(review).unwrap().unwrap(), before);
        assert_eq!(
            rig.store.ask_artifact_pointers(ask).unwrap()[0].artifact_id,
            first
        );
        assert_eq!(
            artifact_count(),
            count,
            "the refused round must leave no new artifacts"
        );
    }

    #[test]
    fn concurrent_review_replies_and_round_use_one_refreshed_attachment() {
        let rig = Rig::new("ask-refresh-parallel-review-replies");
        let path = rig.dir.join("draft.md");
        let original_bytes = vec![b'a'; 16_407];
        let revised = vec![b'b'; 19_283];
        std::fs::write(&path, &original_bytes).unwrap();
        let caller = ArtifactCaller {
            agent_id: "head-a".into(),
            project_id: None,
        };
        let original = artifacts_v2::create_from_read_path(
            json!({"kind": "file", "title": "Draft", "mime": "text/markdown",
            "bytes_b64": base64::engine::general_purpose::STANDARD.encode(&original_bytes)}),
            &rig.store,
            &caller,
            &path,
        )
        .unwrap()["artifact_id"]
            .as_str()
            .unwrap()
            .to_owned();
        let input =
            serde_json::from_value(json!({"requestID": "ask-parallel", "recipientKind": "user",
            "askerSessionID": "ses-a", "question": "Ready?", "blocking": false, "askedAt": 1}))
            .unwrap();
        rig.store
            .record_with_attachments_and_artifacts(&input, &[], &[original.clone()], 262144)
            .unwrap();
        let opened = crate::reviews::create_artifact(&json!({"sendId": "notes", "subject": {"kind": "artifact", "artifact": original,
            "sha256": sha256(&original_bytes), "ask": "ask-parallel"},
            "notes": [{"kind": "comment", "text": "First note."}, {"kind": "comment", "text": "Second note."}]}),
            &rig.store, 2, crate::reviews::ArtifactSubject {
                record: rig.store.artifact(&original).unwrap().unwrap(), agent: "head-a".into(),
                source: json!({"ask": "ask-parallel", "revision": 1, "title": "Draft"}),
            }).unwrap();
        let review = opened["review"]["id"].as_str().unwrap();
        std::fs::write(&path, &revised).unwrap();
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
        let replies = std::thread::scope(|scope| {
            let handles: Vec<_> = ["n1", "n2"]
                .into_iter()
                .map(|note| {
                    let rig = &rig;
                    let barrier = barrier.clone();
                    let caller = &caller;
                    scope.spawn(move || {
                        AFTER_READ.with(|hook| {
                            *hook.borrow_mut() = Some(Box::new(move || {
                                barrier.wait();
                            }))
                        });
                        rig.store
                            .review_agent_reply(
                                Some(&prefrontal_core_store::reviews::RespondInput {
                                    review_id: review.into(),
                                    note_id: note.into(),
                                    author: prefrontal_core_store::reviews::ReviewParty::agent(
                                        "head-a",
                                    ),
                                    text: "Addressed.".into(),
                                    send: None,
                                    notify_agent: false,
                                    now: 3,
                                }),
                                None,
                                None,
                            )
                            .unwrap()
                            .unwrap();
                        refresh(
                            &rig.store,
                            "ask-parallel",
                            "ses-a",
                            Ok(caller.clone()),
                            &[],
                            3,
                        )
                    })
                })
                .collect();
            handles
                .into_iter()
                .map(|handle| handle.join().unwrap())
                .collect::<Vec<_>>()
        });
        let current = rig.store.ask_artifact_pointers("ask-parallel").unwrap();
        assert_eq!(current.len(), 1);
        assert_ne!(current[0].artifact_id, original, "{replies:?}");
        assert_eq!(
            artifacts_v2::read_core_file(&rig.store, &current[0].artifact_id).unwrap(),
            revised
        );
        let projection = rig
            .store
            .ask_wire_projection(&rig.store.get("ask-parallel").unwrap().unwrap())
            .unwrap();
        assert_eq!(projection["revision"], 2);
        assert_eq!(
            projection["attachments"][0]["earlier"][0]["artifactId"],
            original
        );
        let edge = rig.store.with_board_write_for_test(|conn| conn.query_row(
            "SELECT COUNT(*),MIN(replaced_artifact_id),MIN(replacing_artifact_id),MIN(revision) FROM ask_artifact_replacement WHERE request_id=?1",
            ["ask-parallel"], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?, row.get::<_, String>(2)?, row.get::<_, i64>(3)?)))).unwrap();
        assert_eq!(
            edge,
            (1, original.clone(), current[0].artifact_id.clone(), 2)
        );
        let before_round = rig.store.review_get(review).unwrap().unwrap();
        assert_eq!(before_round.subject["artifact"], original);
        assert!(before_round.ask_request_id.is_none());
        assert_eq!(
            before_round
                .notes
                .iter()
                .map(|note| note.replies.len())
                .collect::<Vec<_>>(),
            vec![1, 1]
        );
        let (round, attachment) = crate::reviews::tool::prepare_round(
            &rig.store,
            &before_round,
            &sha256(&revised),
            4,
            None,
            &caller,
        )
        .unwrap();
        let write = rig
            .store
            .review_round_with_ask_artifact(&round, "ask-parallel", attachment.as_deref().unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(write.round, Some(2));
        assert_eq!(
            rig.store.review_get(review).unwrap().unwrap().subject["artifact"],
            current[0].artifact_id
        );
        assert_eq!(
            replies.iter().filter(|reply| reply.is_empty()).count(),
            1,
            "{replies:?}"
        );
        let refreshed: Vec<_> = replies.iter().flatten().collect();
        assert_eq!(refreshed.len(), 1, "{replies:?}");
        assert_eq!(refreshed[0]["refreshed"], true, "{replies:?}");
    }

    #[test]
    fn explicit_new_artifact_skips_refresh_of_the_previous_copy_of_its_source() {
        let rig = Rig::new("ask-refresh-explicit-source");
        let path = rig.dir.join("draft.md");
        let caller = ArtifactCaller {
            agent_id: "head-a".into(),
            project_id: None,
        };
        let create = |title: &str, bytes: &[u8]| {
            artifacts_v2::create_from_read_path(json!({"kind": "file", "title": title,
                "mime": "text/markdown", "bytes_b64": base64::engine::general_purpose::STANDARD.encode(bytes)}),
                &rig.store, &caller, &path).unwrap()["artifact_id"].as_str().unwrap().to_owned()
        };
        std::fs::write(&path, b"old").unwrap();
        let old = create("Draft", b"old");
        let input =
            serde_json::from_value(json!({"requestID": "ask-explicit", "recipientKind": "user",
            "askerSessionID": "ses-a", "question": "Ready?", "blocking": false, "askedAt": 1}))
            .unwrap();
        rig.store
            .record_with_attachments_and_artifacts(&input, &[], &[old.clone()], 262144)
            .unwrap();
        std::fs::write(&path, b"new").unwrap();
        let explicit = create("Draft, revision 2", b"new");
        let reports = refresh(
            &rig.store,
            "ask-explicit",
            "ses-a",
            Ok(caller),
            &[explicit.clone()],
            2,
        );
        assert!(reports.is_empty(), "{reports:?}");
        assert_eq!(
            rig.store.ask_artifact_pointers("ask-explicit").unwrap()[0].artifact_id,
            old
        );
        assert!(rig
            .store
            .refresh_ask_artifact("ask-explicit", "ses-a", &old, &explicit, None, 2)
            .unwrap());
        let row = rig
            .store
            .ask_wire_projection(&rig.store.get("ask-explicit").unwrap().unwrap())
            .unwrap();
        assert_eq!(row["revision"], 2);
        assert_eq!(row["attachments"][0]["title"], "Draft, revision 2");
        assert_eq!(
            row["attachments"][0]["earlier"].as_array().unwrap().len(),
            1
        );
    }

    #[test]
    fn refresh_is_a_no_op_when_the_source_returns_to_an_already_current_copy() {
        let rig = Rig::new("ask-refresh-duplicate-copy");
        let path = rig.dir.join("draft.md");
        let old = attached_file(&rig, &path, b"old draft");
        let new = attached_file(&rig, &path, b"second draft");
        let ask = "ask-duplicate-copy";
        let input = serde_json::from_value(json!({"requestID": ask, "recipientKind": "user",
            "askerSessionID": "ses-a", "question": "Ready?", "blocking": false}))
        .unwrap();
        rig.store
            .record_with_attachments_and_artifacts(&input, &[], &[old, new], 262144)
            .unwrap();
        let before = rig.store.ask_artifact_pointers(ask).unwrap();

        std::fs::write(&path, b"old draft").unwrap();
        let caller = artifacts_v2::owner_from_session(&rig.store, Some("ses-a"));
        let reports = refresh(&rig.store, ask, "ses-a", caller, &[], 2);

        assert!(reports.is_empty(), "{reports:?}");
        assert_eq!(rig.store.ask_artifact_pointers(ask).unwrap(), before);
    }

    #[test]
    fn refresh_reply_renders_placeholder_with_facts_and_failure_reason() {
        let text = render(&json!([
            {"title": "Design", "path": "/design.md", "oldBytes": 7, "newBytes": 11, "refreshed": true},
            {"title": "Evidence", "path": "/evidence.md", "oldBytes": 3, "refreshed": false, "reason": "the file is missing"}
        ]));
        assert!(
            text.contains("Design (/design.md) changed since you attached it, so core attached its current version (7 → 11 bytes).")
        );
        assert!(text.contains("Evidence (/evidence.md) wasn't refreshed: the file is missing. The ask keeps the copy you attached earlier (3 bytes)."));
    }

    #[test]
    fn source_changed_between_read_and_write_skips_refresh() {
        let rig = Rig::new("ask-refresh-read-race");
        let path = rig.dir.join("draft.md");
        std::fs::write(&path, b"old").unwrap();
        let caller = ArtifactCaller {
            agent_id: "head-a".into(),
            project_id: None,
        };
        let artifact = artifacts_v2::create_from_read_path(
            json!({"kind": "file",
            "title": "Draft", "mime": "text/markdown", "bytes_b64": "b2xk"}),
            &rig.store,
            &caller,
            &path,
        )
        .unwrap();
        let id = artifact["artifact_id"].as_str().unwrap();
        let input =
            serde_json::from_value(json!({"requestID": "ask-race", "recipientKind": "user",
            "askerSessionID": "ses-a", "question": "Ready?", "blocking": false}))
            .unwrap();
        rig.store
            .record_with_attachments_and_artifacts(&input, &[], &[id.to_string()], 262144)
            .unwrap();
        std::fs::write(&path, b"revision").unwrap();
        AFTER_READ.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move || {
                std::fs::write(path, b"changed again").unwrap();
            }))
        });
        let reports = refresh(&rig.store, "ask-race", "ses-a", Ok(caller), &[], 2);
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0]["refreshed"], false);
        assert!(reports[0]["reason"]
            .as_str()
            .unwrap()
            .contains("the file changed again while core was attaching it"));
        assert_eq!(
            rig.store.ask_artifact_pointers("ask-race").unwrap()[0].artifact_id,
            id
        );
        let owned = rig
            .store
            .list_artifacts(
                prefrontal_core_store::ArtifactQueryScope::Owner("head-a"),
                None,
            )
            .unwrap();
        assert_eq!(
            owned
                .iter()
                .map(|record| record.artifact_id.as_str())
                .collect::<Vec<_>>(),
            [id],
            "the copy that could not be attached is not left behind"
        );
    }

    #[test]
    fn attachment_changed_between_read_and_write_skips_refresh() {
        let rig = Rig::new("ask-refresh-cas-race");
        let path = rig.dir.join("draft.md");
        std::fs::write(&path, b"old").unwrap();
        let caller = ArtifactCaller {
            agent_id: "head-a".into(),
            project_id: None,
        };
        let old = artifacts_v2::create_from_read_path(
            json!({"kind": "file",
            "title": "Draft", "mime": "text/markdown", "bytes_b64": "b2xk"}),
            &rig.store,
            &caller,
            &path,
        )
        .unwrap()["artifact_id"]
            .as_str()
            .unwrap()
            .to_string();
        let input =
            serde_json::from_value(json!({"requestID": "ask-race", "recipientKind": "user",
            "askerSessionID": "ses-a", "question": "Ready?", "blocking": false}))
            .unwrap();
        rig.store
            .record_with_attachments_and_artifacts(&input, &[], &[old.clone()], 262144)
            .unwrap();
        let competing = artifacts_v2::create_from_read_path(
            json!({"kind": "file",
            "title": "Draft", "mime": "text/markdown", "bytes_b64": "b3RoZXI="}),
            &rig.store,
            &caller,
            &path,
        )
        .unwrap()["artifact_id"]
            .as_str()
            .unwrap()
            .to_string();
        std::fs::write(&path, b"revision").unwrap();
        let store = rig.store.clone();
        let replacement = competing.clone();
        AFTER_READ.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move || {
                assert!(store
                    .refresh_ask_artifact("ask-race", "ses-a", &old, &replacement, None, 2)
                    .unwrap());
            }))
        });
        let reports = refresh(&rig.store, "ask-race", "ses-a", Ok(caller), &[], 3);
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0]["refreshed"], false);
        assert!(reports[0]["reason"]
            .as_str()
            .unwrap()
            .contains("the attachment changed while core was refreshing it"));
        assert_eq!(
            rig.store.ask_artifact_pointers("ask-race").unwrap()[0].artifact_id,
            competing
        );
    }
}

//! Freeze the latest accepted delivery for review without consulting its live worktree later.
//!
//! The builder runs while the terminal delivery records and task branch still exist. It
//! deliberately computes file changes from Git rather than trusting the worker report.

use prefrontal_process::Command;

use prefrontal_core_store::delivery_snapshot::{
    DeliverySnapshotRow, DeliverySnapshotStoreError, NewDeliverySnapshot,
};
use prefrontal_core_store::AlfonsoCoreStore;
use serde::Serialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeliverySnapshotBuildError(pub String);

impl std::fmt::Display for DeliverySnapshotBuildError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for DeliverySnapshotBuildError {}

impl From<DeliverySnapshotStoreError> for DeliverySnapshotBuildError {
    fn from(error: DeliverySnapshotStoreError) -> Self {
        Self(error.to_string())
    }
}

#[derive(Debug, Serialize)]
struct GateEntry {
    name: String,
    command: String,
    /// JSON encodes these as byte values, preserving non-UTF-8 runner output.
    raw_output: Vec<u8>,
}

fn report_payload(text: Option<&str>) -> Value {
    text.and_then(crate::finalization_contract::declaration_value)
        .unwrap_or(Value::Null)
}

fn value_to_raw_bytes(value: &Value) -> Vec<u8> {
    match value {
        Value::String(text) => text.as_bytes().to_vec(),
        Value::Array(values)
            if values
                .iter()
                .all(|value| value.as_u64().is_some_and(|byte| byte <= u8::MAX as u64)) =>
        {
            values
                .iter()
                .map(|value| value.as_u64().unwrap() as u8)
                .collect()
        }
        _ => serde_json::to_vec(value).unwrap_or_default(),
    }
}

fn gate_entries_json(report: &Value) -> Result<String, DeliverySnapshotBuildError> {
    let entries = report
        .get("gate_entries")
        .or_else(|| report.get("gateEntries"))
        .or_else(|| report.get("verified"))
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let entries = entries
        .into_iter()
        .map(|entry| {
            let object = entry.as_object();
            let text = entry.as_str().unwrap_or_default();
            GateEntry {
                name: object
                    .and_then(|entry| entry.get("name"))
                    .and_then(Value::as_str)
                    .unwrap_or(text)
                    .to_string(),
                command: object
                    .and_then(|entry| entry.get("command"))
                    .and_then(Value::as_str)
                    .unwrap_or(text)
                    .to_string(),
                raw_output: object
                    .and_then(|entry| entry.get("raw_output").or_else(|| entry.get("rawOutput")))
                    .map(value_to_raw_bytes)
                    .unwrap_or_else(|| value_to_raw_bytes(&entry)),
            }
        })
        .collect::<Vec<_>>();
    serde_json::to_string(&entries).map_err(|error| DeliverySnapshotBuildError(error.to_string()))
}

fn json_field_or_empty_array(
    report: &Value,
    names: &[&str],
) -> Result<String, DeliverySnapshotBuildError> {
    let value = names
        .iter()
        .find_map(|name| report.get(*name))
        .cloned()
        .unwrap_or_else(|| json!([]));
    serde_json::to_string(&value).map_err(|error| DeliverySnapshotBuildError(error.to_string()))
}

/// The frozen fence keeps the distinction the store makes: a recorded fence is
/// re-serialised canonically (an explicitly empty one stays `[]`), and a row
/// that recorded no fence freezes as `null`. Folding the absent case into `[]`
/// would tell a reviewer "no fence" for a campaign slice whose fence the mint
/// stored elsewhere.
fn canonical_fence_json(raw: Option<&str>) -> Result<String, DeliverySnapshotBuildError> {
    let value = match raw.filter(|raw| !raw.trim().is_empty()) {
        Some(raw) => serde_json::from_str::<Value>(raw).map_err(|error| {
            DeliverySnapshotBuildError(format!("stored file fence is not valid JSON: {error}"))
        })?,
        None => Value::Null,
    };
    if !(value.is_null() || value.is_array()) {
        return Err(DeliverySnapshotBuildError(
            "stored file fence is neither an array nor absent".to_string(),
        ));
    }
    serde_json::to_string(&value).map_err(|error| DeliverySnapshotBuildError(error.to_string()))
}

fn worktree_field<'a>(
    worktree: &'a Value,
    camel: &str,
    snake: &str,
) -> Result<&'a str, DeliverySnapshotBuildError> {
    worktree
        .get(camel)
        .or_else(|| worktree.get(snake))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| DeliverySnapshotBuildError(format!("delivery worktree is missing {camel}")))
}

fn git_output(repo_root: &str, args: &[&str]) -> Result<Vec<u8>, DeliverySnapshotBuildError> {
    let output = Command::git()
        .args(args)
        .current_dir(repo_root)
        .output()
        .map_err(|error| DeliverySnapshotBuildError(format!("could not run git: {error}")))?;
    if !output.status.success() {
        return Err(DeliverySnapshotBuildError(format!(
            "git {} failed: {}",
            args.join(" "),
            String::from_utf8_lossy(&output.stderr).trim()
        )));
    }
    Ok(output.stdout)
}

fn git_text(repo_root: &str, args: &[&str]) -> Result<String, DeliverySnapshotBuildError> {
    String::from_utf8(git_output(repo_root, args)?).map_err(|error| {
        DeliverySnapshotBuildError(format!(
            "git {} produced non-UTF-8 text: {error}",
            args.join(" ")
        ))
    })
}

fn resolve_branch_head(
    repo_root: &str,
    branch: &str,
) -> Result<String, DeliverySnapshotBuildError> {
    crate::git_input::refuse_option(branch, "branch ref").map_err(DeliverySnapshotBuildError)?;
    let head = git_text(
        repo_root,
        &[
            "rev-parse",
            "--verify",
            "--end-of-options",
            &format!("{branch}^{{commit}}"),
        ],
    )?;
    Ok(head.trim().to_string())
}

fn numstat_paths(
    repo_root: &str,
    base_sha: &str,
    head_sha: &str,
) -> Result<String, DeliverySnapshotBuildError> {
    let range = format!("{base_sha}..{head_sha}");
    crate::git_input::refuse_option(base_sha, "snapshot base ref")
        .map_err(DeliverySnapshotBuildError)?;
    crate::git_input::refuse_option(head_sha, "snapshot head ref")
        .map_err(DeliverySnapshotBuildError)?;
    let output = git_output(
        repo_root,
        &[
            "diff",
            "--numstat",
            "-M50",
            "-z",
            "--end-of-options",
            &range,
            "--",
        ],
    )?;
    let mut changed = crate::git_numstat::parse(&output).map_err(DeliverySnapshotBuildError)?;
    changed.sort_by(|left, right| left.path.cmp(&right.path));
    serde_json::to_string(&changed).map_err(|error| DeliverySnapshotBuildError(error.to_string()))
}

/// Placeholder for symbol-outline data. The snapshot has an optional outline field, but this
/// implementation returns `None` until a deterministic fetcher compares the base and head SHAs.
fn fetch_symbol_outline(
    _repo_root: &str,
    _base_sha: &str,
    _head_sha: &str,
) -> Result<Option<String>, DeliverySnapshotBuildError> {
    Ok(None)
}

/// Freeze the latest delivery for an execution generation, replacing an older capture.
///
/// Git is authoritative for paths and line counts. Worker data only supplies its reported
/// gates and skip reasons, which remain distinguishable from the module-derived diff.
pub fn build_delivery_snapshot(
    store: &AlfonsoCoreStore,
    work_item_id: &str,
    execution_generation: i64,
) -> Result<DeliverySnapshotRow, DeliverySnapshotBuildError> {
    let context = store
        .delivery_snapshot_build_context(work_item_id, execution_generation)?
        .ok_or_else(|| {
            DeliverySnapshotBuildError(format!(
                "delivery snapshot source is absent for {work_item_id} generation {execution_generation}"
            ))
        })?;
    build_snapshot(store, context, None)
}

pub fn capture_delivery_snapshot(
    store: &AlfonsoCoreStore,
    request: &prefrontal_core_store::delivery_snapshot::CaptureRequest,
) -> Result<DeliverySnapshotRow, DeliverySnapshotBuildError> {
    let context = store.delivery_capture_context(request)?.ok_or_else(|| {
        DeliverySnapshotBuildError(format!(
            "delivery snapshot source is absent for {}",
            request.background_task_id
        ))
    })?;
    build_snapshot(store, context, Some(request))
}

fn build_snapshot(
    store: &AlfonsoCoreStore,
    context: prefrontal_core_store::delivery_snapshot::DeliverySnapshotBuildContext,
    request: Option<&prefrontal_core_store::delivery_snapshot::CaptureRequest>,
) -> Result<DeliverySnapshotRow, DeliverySnapshotBuildError> {
    let worktree: Value = serde_json::from_str(&context.worktree_json).map_err(|error| {
        DeliverySnapshotBuildError(format!(
            "stored delivery worktree is not valid JSON: {error}"
        ))
    })?;
    let repo_root = worktree_field(&worktree, "repoRoot", "repo_root")?;
    let branch = worktree_field(&worktree, "branch", "branch")?;
    let base_sha = worktree_field(&worktree, "baseSha", "base_sha")?.to_string();
    let report = report_payload(context.delivery_result_text.as_deref());
    // Resolve once: reported commits may predate later work on the delivery branch.
    let head_sha = resolve_branch_head(repo_root, branch)?;
    let changed_paths_json = numstat_paths(repo_root, &base_sha, &head_sha)?;
    let gate_entries_json = gate_entries_json(&report)?;
    let skip_reasons_json = json_field_or_empty_array(&report, &["skip_reasons", "skipReasons"])?;
    // Include rename sources so review can identify a copied file even after
    // the worker moves it. Keep the existing manifest field names for readers
    // of both full legacy manifests and changed-path-only snapshots.
    let changed_paths: Value = serde_json::from_str(&changed_paths_json)
        .map_err(|error| DeliverySnapshotBuildError(error.to_string()))?;
    let hydration_paths = changed_paths
        .as_array()
        .into_iter()
        .flatten()
        .flat_map(|entry| [entry["path"].as_str(), entry["rename_from"].as_str()])
        .flatten()
        .collect();
    let worktree_path = worktree_field(&worktree, "path", "path")?;
    if request.is_some()
        && !std::fs::metadata(worktree_path).is_ok_and(|metadata| metadata.is_dir())
    {
        return Err(DeliverySnapshotBuildError(format!(
            "delivery checkout is not readable: {worktree_path}"
        )));
    }
    let primary = crate::worktree::primary_checkout(repo_root).ok();
    let mut internal_docs = crate::internal_docs::capture(worktree_path, primary.as_deref())
        .map_err(DeliverySnapshotBuildError)?;
    internal_docs.extend(
        crate::internal_docs::capture_uncarried_ignored(worktree_path)
            .map_err(DeliverySnapshotBuildError)?,
    );
    let internal_docs_json = serde_json::to_string(&internal_docs)
        .map_err(|error| DeliverySnapshotBuildError(error.to_string()))?;
    let hydration_manifest_json =
        crate::worktree::hydration_manifest_json(worktree_path, &hydration_paths)
            .or_else(|| {
                let hydrated = worktree
                    .get("hydratedPaths")
                    .or_else(|| worktree.get("hydrated_paths"))
                    .and_then(Value::as_array)
                    .filter(|paths| !paths.is_empty())?;
                Some(json!({ "roots": hydrated, "source": "task_worktree.hydrated_paths" }))
            })
            .map(|value| serde_json::to_string(&value))
            .transpose()
            .map_err(|error| DeliverySnapshotBuildError(error.to_string()))?;
    let file_fence_json = canonical_fence_json(context.file_fence_json.as_deref())?;
    let policy_digest = format!(
        "{:x}",
        Sha256::digest(
            json!({
                "caps": context.caps_json,
            })
            .to_string()
            .as_bytes()
        )
    );
    let symbol_outline_json = fetch_symbol_outline(repo_root, &base_sha, &head_sha)?;
    let logical = changed_paths_json.len()
        + gate_entries_json.len()
        + skip_reasons_json.len()
        + file_fence_json.len()
        + context.acceptance_criteria_text.len()
        + hydration_manifest_json.as_deref().unwrap_or("").len()
        + symbol_outline_json.as_deref().unwrap_or("").len();
    let logical = logical + internal_docs_json.len();
    let scope_id = context.background_task_id.clone();
    let input = NewDeliverySnapshot {
        work_item_id: context.work_item_id,
        execution_generation: context.execution_generation,
        base_sha,
        head_sha,
        changed_paths_json,
        gate_entries_json,
        skip_reasons_json,
        hydration_manifest_json,
        internal_docs_json,
        file_fence_json,
        acceptance_criteria_text: context.acceptance_criteria_text,
        symbol_outline_json,
        policy_digest,
        built_at_ms: now_ms(),
    };
    let row = match request {
        Some(request) => store.publish_delivery_capture(request, &input),
        None => store.refresh_delivery_snapshot(&input),
    }?;
    prefrontal_core::write_ledger::credit(
        prefrontal_core::write_ledger::Domain::DeliveryReview,
        scope_id,
        logical as u64,
        0,
    );
    Ok(row)
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::worktree::TaskWorktree;

    #[test]
    fn snapshot_payload_keeps_result_tags_inside_json_strings() {
        let payload = json!({
            "status": "completed",
            "verified": ["literal </alfonso_background_result> and <alfonso_background_result> in output"],
        });
        let text = format!("<alfonso_background_result>{payload}</alfonso_background_result>");
        assert_eq!(report_payload(Some(&text)), payload);
    }

    #[test]
    fn snapshot_caller_refs_starting_with_dash_are_refused_by_name() {
        let repo = prefrontal_test_support::scratch_root();
        let repo = repo.to_string_lossy();
        let injected = "--output=injected-output";
        for result in [
            resolve_branch_head(&repo, injected),
            numstat_paths(&repo, "HEAD", injected),
            numstat_paths(&repo, injected, "HEAD"),
        ] {
            let error = result.unwrap_err().to_string();
            assert!(
                error.contains(injected) && error.contains("refused"),
                "{error}"
            );
        }
    }

    #[test]
    fn an_unrecorded_fence_freezes_as_null_and_an_empty_one_as_empty() {
        // Folding the absent case into [] published "no fence" as review
        // provenance for every campaign slice.
        assert_eq!(canonical_fence_json(None).unwrap(), "null");
        assert_eq!(canonical_fence_json(Some("  ")).unwrap(), "null");
        assert_eq!(canonical_fence_json(Some("[]")).unwrap(), "[]");
        assert_eq!(
            canonical_fence_json(Some("[ \"src/a.rs\" ,\"src/b.rs\"]")).unwrap(),
            "[\"src/a.rs\",\"src/b.rs\"]"
        );
        assert!(canonical_fence_json(Some("{\"fileFence\":[]}")).is_err());
        assert!(canonical_fence_json(Some("not json")).is_err());
    }
    use prefrontal_core::manager::store::ManagerTaskStore;
    use prefrontal_core::manager::task_record::{RecordTaskInput, SnapshotTaskResultInput};
    use prefrontal_core::work_graph::store::WorkGraphStore;
    use prefrontal_core::work_graph::types::{CreateWorkItemInput, WorkItemType};
    use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests};

    fn command(directory: &std::path::Path, args: &[&str]) -> String {
        let output = Command::new("git")
            .args(args)
            .current_dir(directory)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "git {} failed: {}",
            args.join(" "),
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap().trim().to_string()
    }

    fn fresh_store(name: &str) -> AlfonsoCoreStore {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = prefrontal_test_support::scratch_root().join(format!(
            "delivery-snapshot-builder-{}-{nanos}-{name}.db",
            std::process::id()
        ));
        let module_id = format!("delivery-snapshot-builder-{}-{nanos}", std::process::id());
        open_migrated_for_tests(&dev_descriptor(&module_id, path.to_string_lossy())).unwrap()
    }

    fn git_fixture(name: &str) -> (std::path::PathBuf, String, String, String) {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = prefrontal_test_support::scratch_root().join(format!(
            "delivery-snapshot-git-{}-{nanos}-{name}",
            std::process::id()
        ));
        std::fs::create_dir_all(&path).unwrap();
        command(&path, &["init"]);
        command(&path, &["config", "user.email", "test@example.com"]);
        command(&path, &["config", "user.name", "Snapshot Test"]);
        std::fs::write(path.join("base.txt"), "base\n").unwrap();
        command(&path, &["add", "."]);
        command(&path, &["commit", "-m", "base"]);
        let base = command(&path, &["rev-parse", "HEAD"]);
        std::fs::write(path.join("actual.rs"), "fn actual() {}\n").unwrap();
        command(&path, &["add", "."]);
        command(&path, &["commit", "-m", "actual change"]);
        let head = command(&path, &["rev-parse", "HEAD"]);
        let branch = command(&path, &["branch", "--show-current"]);
        (path, base, head, branch)
    }

    fn seed_builder_source(
        store: &AlfonsoCoreStore,
        worktree: TaskWorktree,
        report: &str,
    ) -> String {
        let mut input = CreateWorkItemInput::new(WorkItemType::Task, "snapshot source");
        input.acceptance_criteria = Some("keep the source criteria".into());
        let item = store.create_item(&input).unwrap();
        let task_id = "bg_delivery_snapshot";
        store
            .record_task(
                &RecordTaskInput {
                    background_task_id: task_id.into(),
                    task_state: Some("completing".into()),
                    status_snapshot: "completing".into(),
                    worktree_json: Some(serde_json::to_string(&worktree).unwrap()),
                    ..Default::default()
                },
                10,
            )
            .unwrap();
        store.link_execution(&item.id, task_id).unwrap();
        store
            .snapshot_result(&SnapshotTaskResultInput {
                background_task_id: task_id.into(),
                result_text: Some(report.into()),
                source_session_id: "ses_delivery_snapshot".into(),
                snapshotted_at: 11,
                ..Default::default()
            })
            .unwrap();
        item.id
    }

    #[test]
    fn changed_paths_are_derived_from_git_not_the_worker_report() {
        let store = fresh_store("diff-derived");
        let (repo, base, head, branch) = git_fixture("diff-derived");
        let item_id = seed_builder_source(
            &store,
            TaskWorktree {
                path: repo.to_string_lossy().into_owned(),
                branch,
                base_sha: base,
                repo_root: repo.to_string_lossy().into_owned(),
                hydrated_paths: vec![],
                hydration_errors: vec![],
                launch_hydration_omissions: Vec::new(),
                hydration_pending: false,
                pending_create: false,
                project_id_hint: None,
                execution_binding: None,
                uncommitted_parent_entries: Vec::new(),
                build_output_removed: None,
                checkout_sha: None,
                git_admin_id: None,
            },
            &format!(
                "<alfonso_background_result>\n{{\"commit_sha\":\"{head}\",\"changed_files\":[\"invented.txt\"],\"verified\":[{{\"name\":\"unit\",\"command\":\"cargo test\",\"raw_output\":[0,255]}}]}}\n</alfonso_background_result>"
            ),
        );

        let snapshot = build_delivery_snapshot(&store, &item_id, 1).unwrap();
        let paths: Value = serde_json::from_str(&snapshot.changed_paths_json).unwrap();
        assert_eq!(paths.as_array().unwrap().len(), 1);
        assert_eq!(paths[0]["path"], "actual.rs");
        assert!(
            paths
                .as_array()
                .unwrap()
                .iter()
                .all(|path| path["path"] != "invented.txt"),
            "the worker report is not an authority for changed paths"
        );
        let gates: Value = serde_json::from_str(&snapshot.gate_entries_json).unwrap();
        assert_eq!(gates[0]["raw_output"], json!([0, 255]));
        assert_eq!(snapshot.hydration_manifest_json, None);
        assert_eq!(snapshot.symbol_outline_json, None);
    }

    #[test]
    fn snapshot_freezes_branch_tip_after_the_reported_commit() {
        let store = fresh_store("later-commit");
        let (repo, base, reported, branch) = git_fixture("later-commit");
        std::fs::write(repo.join("later.rs"), "fn later() {}\n").unwrap();
        command(&repo, &["add", "."]);
        command(&repo, &["commit", "-m", "after worker report"]);
        let tip = command(&repo, &["rev-parse", "HEAD"]);
        let item_id = seed_builder_source(
            &store,
            TaskWorktree {
                path: repo.to_string_lossy().into_owned(),
                branch,
                base_sha: base,
                repo_root: repo.to_string_lossy().into_owned(),
                hydrated_paths: vec![],
                hydration_errors: vec![],
                launch_hydration_omissions: Vec::new(),
                hydration_pending: false,
                pending_create: false,
                project_id_hint: None,
                execution_binding: None,
                uncommitted_parent_entries: Vec::new(),
                build_output_removed: None,
                checkout_sha: None,
                git_admin_id: None,
            },
            &format!("<alfonso_background_result>{{\"mutation_evidence\":[],\"confidence\":null,\"least_confident\":[],\"status\":\"completed\",\"commit_sha\":\"{reported}\"}}</alfonso_background_result>"),
        );
        let snapshot = build_delivery_snapshot(&store, &item_id, 1).unwrap();
        assert_eq!(snapshot.head_sha, tip);
        let paths: Value = serde_json::from_str(&snapshot.changed_paths_json).unwrap();
        assert_eq!(paths.as_array().unwrap().len(), 2);
        assert_eq!(paths[0]["path"], "actual.rs");
        assert_eq!(paths[1]["path"], "later.rs");
    }

    #[test]
    fn snapshot_keeps_main_checkout_references_for_retry_but_not_settlement() {
        use crate::internal_docs::{
            carry_retry_documents, carry_snapshot_documents, content_hash, parse,
            uncaptured_delivery_docs, FILE_CAP, ROOT,
        };
        use crate::worktree_runtime::service_items::load_retry_internal_docs;

        let store = fresh_store("copied-internal-docs");
        let (repo, base, _, _) = git_fixture("copied-internal-docs");
        let worker = repo.with_extension("worker");
        let branch = "worker-docs";
        command(
            &repo,
            &["worktree", "add", "-b", branch, worker.to_str().unwrap()],
        );
        std::fs::write(repo.join(".git/info/exclude"), "/.cortexkit/\n").unwrap();
        let folder = format!("{ROOT}/reports");
        let copied = format!("{folder}/copied.md");
        let large = format!("{folder}/copied-large.txt");
        let large_body = vec![b'x'; FILE_CAP + 1];
        for root in [&repo, &worker] {
            std::fs::create_dir_all(root.join(&folder)).unwrap();
            std::fs::write(root.join(&copied), "parent copy").unwrap();
            std::fs::write(root.join(&large), &large_body).unwrap();
        }
        let changed = format!("{folder}/changed.md");
        let new = format!("{folder}/new.md");
        std::fs::write(repo.join(&changed), "before").unwrap();
        std::fs::write(worker.join(&changed), "edited").unwrap();
        std::fs::write(worker.join(&new), "new report").unwrap();

        let checkout = TaskWorktree {
            path: worker.to_string_lossy().into_owned(),
            branch: branch.into(),
            base_sha: base,
            repo_root: repo.to_string_lossy().into_owned(),
            hydrated_paths: vec![],
            hydration_errors: vec![],
            launch_hydration_omissions: Vec::new(),
            hydration_pending: false,
            pending_create: false,
            project_id_hint: None,
            execution_binding: None,
            uncommitted_parent_entries: Vec::new(),
            build_output_removed: None,
            checkout_sha: None,
            git_admin_id: None,
        };
        let item_id = seed_builder_source(&store, checkout.clone(), "{}");
        let snapshot = build_delivery_snapshot(&store, &item_id, 1).unwrap();
        let frozen = &snapshot.internal_docs_json;
        let raw: Vec<Value> = serde_json::from_str(frozen).unwrap();
        for (path, body) in [
            (&copied, &b"parent copy"[..]),
            (&large, large_body.as_slice()),
        ] {
            let entry = raw
                .iter()
                .find(|doc| doc["path"].as_str() == Some(path))
                .unwrap();
            assert_eq!(entry["main_checkout_sha256"], content_hash(body));
            assert!(entry.get("content_base64").is_none());
            assert!(entry.get("skipped").is_none());
        }
        assert!(
            frozen.len() < 1024,
            "references must not freeze the file bodies"
        );
        assert!(uncaptured_delivery_docs(frozen).unwrap().is_empty());
        let docs = parse(&snapshot.internal_docs_json).unwrap();
        assert_eq!(
            docs.iter().map(|doc| doc.path.as_str()).collect::<Vec<_>>(),
            [changed.as_str(), new.as_str()],
        );
        assert!(docs.iter().all(|doc| doc.content_base64.is_some()));

        let previous = store.get_task("bg_delivery_snapshot").unwrap().unwrap();
        let copy_to_retry = |branch: &str| {
            let retry = repo.with_extension(branch);
            command(
                &repo,
                &["worktree", "add", "-b", branch, retry.to_str().unwrap()],
            );
            let retry_checkout = TaskWorktree {
                path: retry.to_string_lossy().into_owned(),
                branch: branch.into(),
                ..checkout.clone()
            };
            let capture =
                load_retry_internal_docs(&store, &item_id, &previous, &checkout, i64::MAX)
                    .unwrap()
                    .unwrap();
            let (hashes, notice) =
                carry_retry_documents(capture, &retry_checkout, &item_id).unwrap();
            assert_eq!(
                std::fs::read_to_string(retry.join(&new)).unwrap(),
                "new report"
            );
            assert_eq!(std::fs::read(retry.join(&large)).unwrap(), large_body);
            assert_eq!(hashes.get(&large), Some(&content_hash(&large_body)));
            (retry, hashes, notice)
        };
        let (live_retry, hashes, notice) = copy_to_retry("live-retry");
        assert_eq!(
            std::fs::read_to_string(live_retry.join(&copied)).unwrap(),
            "parent copy"
        );
        assert_eq!(hashes.get(&copied), Some(&content_hash(b"parent copy")));
        assert!(notice.is_none(), "{notice:?}");

        command(
            &repo,
            &["worktree", "remove", "--force", worker.to_str().unwrap()],
        );
        std::fs::write(repo.join(&copied), "newest main").unwrap();
        let (fallback_retry, hashes, notice) = copy_to_retry("fallback-retry");
        assert!(!fallback_retry.join(&copied).exists());
        assert!(!hashes.contains_key(&copied));
        let notice = notice.unwrap();
        assert!(
            notice.contains(&copied) && notice.contains("main checkout file changed since capture"),
            "{notice}"
        );

        let (carried, _) = carry_snapshot_documents(
            snapshot.internal_docs_json,
            repo.to_str().unwrap(),
            &item_id,
        )
        .unwrap();
        assert_eq!(carried.len(), 2);
        assert_eq!(
            std::fs::read_to_string(repo.join(&new)).unwrap(),
            "new report"
        );
        let changed_destination = carried.keys().find(|path| *path != &new).unwrap();
        assert_eq!(
            std::fs::read_to_string(repo.join(changed_destination)).unwrap(),
            "edited"
        );
        assert_eq!(
            std::fs::read_to_string(repo.join(&changed)).unwrap(),
            "before"
        );
        assert_eq!(
            std::fs::read_to_string(repo.join(&copied)).unwrap(),
            "newest main"
        );
    }

    #[test]
    fn hydration_provenance_freezes_only_changed_paths_from_the_sidecar() {
        let store = fresh_store("hydration-sidecar");
        let (repo, base, _, branch) = git_fixture("hydration-sidecar");
        std::fs::write(repo.join("authored.rs"), "fn authored() {}\n").unwrap();
        command(&repo, &["add", "."]);
        command(&repo, &["commit", "-m", "worker-authored file"]);
        let head = command(&repo, &["rev-parse", "HEAD"]);
        let worktree_path = repo.to_string_lossy().into_owned();
        let mut files = serde_json::Map::new();
        files.insert("actual.rs".into(), json!("copied-fingerprint"));
        for index in 0..1000 {
            files.insert(
                format!("unrelated/{index}.txt"),
                json!("unrelated-fingerprint"),
            );
        }
        let sidecar = json!({
            "version": 1, "roots": ["actual.rs", "unrelated"], "files": files,
            "contentDigests": {"actual.rs": "copied-digest", "unrelated/0.txt": "unused-digest"},
            "linkTargets": {"actual.rs": [97], "unrelated/0.txt": [98]},
            "ignoredLeaves": ["unrelated/1.txt"],
            "fallbackIgnoredDirectories": ["unrelated"],
            "fallbackHiddenFiles": ["unrelated/2.txt"],
        })
        .to_string();
        std::fs::write(format!("{worktree_path}.hydrated"), &sidecar).unwrap();
        let item_id = seed_builder_source(
            &store,
            TaskWorktree {
                path: worktree_path.clone(),
                branch,
                base_sha: base,
                repo_root: worktree_path.clone(),
                hydrated_paths: vec!["actual.rs".into(), "unrelated".into()],
                hydration_errors: vec![],
                launch_hydration_omissions: Vec::new(),
                hydration_pending: false,
                pending_create: false,
                project_id_hint: None,
                execution_binding: None,
                uncommitted_parent_entries: Vec::new(),
                build_output_removed: None,
                checkout_sha: None,
                git_admin_id: None,
            },
            &format!(
                "<alfonso_background_result>\n{{\"commit_sha\":\"{head}\",\"changed_files\":[],\"verified\":[]}}\n</alfonso_background_result>"
            ),
        );

        let snapshot = build_delivery_snapshot(&store, &item_id, 1).unwrap();
        let manifest: Value =
            serde_json::from_str(snapshot.hydration_manifest_json.as_deref().unwrap()).unwrap();
        assert_eq!(manifest["roots"], json!(["actual.rs"]));
        assert_eq!(
            manifest["files"],
            json!({"actual.rs": "copied-fingerprint"})
        );
        assert_eq!(
            manifest["contentDigests"],
            json!({"actual.rs": "copied-digest"})
        );
        assert_eq!(manifest["linkTargets"], json!({"actual.rs": [97]}));
        assert!(manifest.get("ignoredLeaves").is_none());
        assert!(manifest.get("fallbackIgnoredDirectories").is_none());
        assert!(manifest.get("fallbackHiddenFiles").is_none());
        let changed: Value = serde_json::from_str(&snapshot.changed_paths_json).unwrap();
        assert_eq!(changed.as_array().unwrap().len(), 2);
        assert_eq!(changed[0]["path"], "actual.rs");
        assert_eq!(changed[1]["path"], "authored.rs");
        // The files map includes the copied path, but not the worker-authored path.
        assert!(manifest["files"].get("actual.rs").is_some());
        assert!(manifest["files"].get("authored.rs").is_none());
        assert_eq!(manifest["fullManifest"]["counts"]["files"], 1001);
        assert_eq!(manifest["fullManifest"]["counts"]["roots"], 2);
        assert_eq!(manifest["fullManifest"]["bytes"], sidecar.len());
        assert_eq!(
            manifest["fullManifest"]["sha256"],
            format!("{:x}", Sha256::digest(sidecar.as_bytes()))
        );
        assert!(snapshot.hydration_manifest_json.as_ref().unwrap().len() < 2048);
        assert_eq!(
            std::fs::read_to_string(format!("{worktree_path}.hydrated")).unwrap(),
            sidecar
        );

        // Sidecar gone but hydration recorded on the worktree: the paths freeze
        // with their source named, never a null that reads as unhydrated.
        std::fs::remove_file(format!("{worktree_path}.hydrated")).unwrap();
        let store = fresh_store("hydration-sidecar-gone");
        let branch = command(&repo, &["branch", "--show-current"]);
        let item_id = seed_builder_source(
            &store,
            TaskWorktree {
                path: worktree_path.clone(),
                branch,
                base_sha: command(&repo, &["rev-parse", "HEAD~1"]),
                repo_root: worktree_path.clone(),
                hydrated_paths: vec!["target".into()],
                hydration_errors: vec![],
                launch_hydration_omissions: Vec::new(),
                hydration_pending: false,
                pending_create: false,
                project_id_hint: None,
                execution_binding: None,
                uncommitted_parent_entries: Vec::new(),
                build_output_removed: None,
                checkout_sha: None,
                git_admin_id: None,
            },
            &format!(
                "<alfonso_background_result>\n{{\"commit_sha\":\"{head}\",\"changed_files\":[],\"verified\":[]}}\n</alfonso_background_result>"
            ),
        );
        let snapshot = build_delivery_snapshot(&store, &item_id, 1).unwrap();
        let fallback: Value =
            serde_json::from_str(snapshot.hydration_manifest_json.as_deref().unwrap()).unwrap();
        assert_eq!(fallback["roots"], json!(["target"]));
        assert_eq!(fallback["source"], "task_worktree.hydrated_paths");
    }

    #[test]
    fn changed_paths_record_rename_sources_from_git_numstat() {
        let (repo, base, _, _) = git_fixture("rename");
        std::fs::rename(repo.join("base.txt"), repo.join("renamed.txt")).unwrap();
        command(&repo, &["add", "-A"]);
        command(&repo, &["commit", "-m", "rename base"]);
        let head = command(&repo, &["rev-parse", "HEAD"]);

        let changed_paths = numstat_paths(repo.to_str().unwrap(), &base, &head).unwrap();
        let paths: Value = serde_json::from_str(&changed_paths).unwrap();
        let renamed = paths
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["path"] == "renamed.txt")
            .unwrap();
        assert_eq!(renamed["rename_from"], "base.txt");
        let sidecar = format!("{}.hydrated", repo.display());
        std::fs::write(&sidecar, r#"{"version":1,"roots":["base.txt"],"files":{"base.txt":"original-copy","unrelated.txt":"unused"}}"#).unwrap();
        let paths = paths
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|entry| [entry["path"].as_str(), entry["rename_from"].as_str()])
            .flatten()
            .collect();
        let manifest =
            crate::worktree::hydration_manifest_json(repo.to_str().unwrap(), &paths).unwrap();
        assert_eq!(manifest["files"], json!({"base.txt": "original-copy"}));
        std::fs::remove_file(sidecar).unwrap();
    }
}

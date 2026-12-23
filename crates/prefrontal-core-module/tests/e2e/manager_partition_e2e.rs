#![forbid(unsafe_code)]

use crate::common;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use rusqlite::Connection;
use serde_json::{json, Value};

use common::host_rig::{
    spawn_llm_runner_provider, spawn_routing_provider, spawn_tool_role_provider, HostState,
    LlmRunnerState, Rig,
};
use common::{connect_consumer, wait_for_catalog};

fn audit_classify_text(size: usize) -> String {
    json!({
        "schema": 1,
        "class": "AUDIT",
        "evidence_mode": "shared",
        "execution_mode": "vocabulary-restricted",
        "panel_spec": {
            "size": size,
            "iq_floor": 30,
            "diversity": "none",
            "class": "AUDIT",
            "temperature_spread": [0.2]
        },
        "gather": true
    })
    .to_string()
}

fn universal_audit_reply(size: usize) -> Value {
    let text = json!({
        "schema": 1,
        "class": "AUDIT",
        "evidence_mode": "shared",
        "execution_mode": "vocabulary-restricted",
        "panel_spec": {
            "size": size,
            "iq_floor": 30,
            "diversity": "none",
            "class": "AUDIT",
            "temperature_spread": [0.2]
        },
        "gather": true,
        "interpretation": "Audit the partitioned scope.",
        "scope": ["README.md"],
        "snippets": [{ "path": "README.md", "startLine": 1, "endLine": 1 }],
        "omissions": [],
        "verdict_status": "final",
        "based_on": 0,
        "claims": [],
        "residual_gaps": [],
        "narrative": "The partition consultation completed.",
        "recommendation": null
    })
    .to_string();
    json!({
        "messages": [{
            "ordinal": 1,
            "message": {
                "role": "assistant",
                "content": [
                    { "type": "text", "text": text },
                    { "type": "turn_end", "stop_reason": "stop" }
                ]
            }
        }],
        "lineage_state": {
            "last_run_id": "run-partition",
            "state": "completed",
            "reason": "Completed",
            "error": null
        }
    })
}

async fn start_partition_rig(label: &str) -> (Rig, Arc<Mutex<LlmRunnerState>>) {
    // Parent and child consults need authoritative folder resolution when they
    // open routing scopes. The default rig advertises project-identity support
    // but disables the registry requests that resolve those folders.
    let rig = Rig::start_with_projects_registry(
        label,
        "provider-primary",
        HostState::default(),
        |root| {
            let output = std::process::Command::new("git")
                .args(["init", "-q"])
                .current_dir(root)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "git init: {}",
                String::from_utf8_lossy(&output.stderr)
            );
        },
    )
    .await;
    let mut llm_state = LlmRunnerState::default();
    llm_state.read_response = universal_audit_reply(1);
    llm_state.status_response = json!({ "state": "completed", "run_id": "run-partition" });
    llm_state
        .read_text_by_prompt_fragment
        .push(("Classify the request".into(), audit_classify_text(1)));
    // The gather reply decoder is strict (unknown fields and id-less snippets are refused),
    // so gather rounds, the parent's and every partition child's, get a contract-shaped
    // reply, not the universal reply above.
    llm_state.read_text_by_prompt_fragment.push((
        "Gather source-backed repository context".into(),
        json!({
            "interpretation": "Audit the partitioned scope.",
            "snippets": [{ "id": "readme", "path": "README.md", "startLine": 1, "endLine": 1 }],
            "omissions": []
        })
        .to_string(),
    ));
    // Parent aggregation only accepts narrative + recommendation keys.
    llm_state.read_text_by_prompt_fragment.push((
        "CROSS-PARTITION AGGREGATION".into(),
        json!({
            "narrative": "Cross-partition aggregation completed for the audit.",
            "recommendation": []
        })
        .to_string(),
    ));
    let llm = Arc::new(Mutex::new(llm_state));
    let _llm_stop = spawn_llm_runner_provider(&rig.daemon.connection_file, Arc::clone(&llm)).await;
    let _routing_stop = spawn_routing_provider(&rig.daemon.connection_file).await;
    // Gather sessions read the repository through the provider's `reader` preset,
    // so the stand-in answers tool.catalog as a tool-provider/v1 role does.
    let (_aft_stop, _) = spawn_tool_role_provider(
        &rig.daemon.connection_file,
        "aft-partition",
        &[("read", &["code.read/v1"]), ("aft_search", &[])],
    )
    .await;
    let mut consumer = connect_consumer(&rig.daemon.connection_file).await;
    for module in ["broca", "striatum", "aft-partition"] {
        wait_for_catalog(&mut consumer, module, Duration::from_secs(5)).await;
    }
    std::mem::forget((_llm_stop, _routing_stop, _aft_stop));
    (rig, llm)
}

fn git(rig: &Rig, args: &[&str]) -> String {
    let output = std::process::Command::new("git")
        .args([
            "-c",
            "user.name=Partition Test",
            "-c",
            "user.email=partition@example.invalid",
            "-c",
            "commit.gpgsign=false",
        ])
        .args(args)
        .current_dir(&rig.project_root)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap().trim().to_string()
}

fn commit_all(rig: &Rig, message: &str) -> String {
    git(rig, &["add", "-A"]);
    git(rig, &["commit", "-qm", message]);
    git(rig, &["rev-parse", "HEAD"])
}

/// A commit range under review: the base commit and the head commit on top of it.
struct ReviewRange {
    base: String,
    head: String,
}

impl ReviewRange {
    fn short(sha: &str) -> &str {
        &sha[..7]
    }

    /// Name the range by the head commit and its base.
    fn prompt(&self) -> String {
        // Full IDs: a seven-character abbreviation can be all digits, and prose reads that as a number, not a revision.
        format!(
            "Audit the HEAD commit {} of this repository (base {}) for partition feasibility.",
            self.head, self.base
        )
    }

    fn label(&self) -> String {
        format!("{}..{}", Self::short(&self.base), Self::short(&self.head))
    }
}

/// Twelve packages written on top of the fixture's base files.
fn write_packages(rig: &Rig) {
    // The mock roster has no catalog context window, so its package ceiling is
    // (128_000 - 32_000 - 16_000) / 2 = 40_000 tokens. Twelve independent
    // ~3_000-token packages exceed the splitter's 85% threshold (34_000),
    // while each child remains below the 40_000-token hard cap.
    for index in 0..12 {
        let dir = rig.project_root.join(format!("pkg{index}"));
        std::fs::create_dir_all(&dir).unwrap();
        let body = format!("// package {index}\n{}", "x".repeat(12_000));
        std::fs::write(dir.join("mod.rs"), body).unwrap();
    }
}

fn write_base_files(rig: &Rig) {
    git(rig, &["init", "-q"]);
    std::fs::write(rig.project_root.join("README.md"), "partition fixture\n").unwrap();
    std::fs::write(
        rig.project_root.join("Cargo.toml"),
        "[package]\nname=\"p\"\n",
    )
    .unwrap();
    std::fs::write(rig.project_root.join("Cargo.lock"), "# lock\n").unwrap();
}

/// A repository whose head commit adds twelve packages on top of a small base.
/// The range is what the audit names, and it is too large for one package.
fn seed_oversized_range(rig: &Rig) -> ReviewRange {
    write_base_files(rig);
    let base = commit_all(rig, "base");
    write_packages(rig);
    let head = commit_all(rig, "add packages");
    ReviewRange { base, head }
}

/// The oversized packages are already in the base commit and the head commit
/// changes one small file: the repository is too large for one package, the
/// range under review is not.
fn seed_small_range_in_oversized_repo(rig: &Rig) -> ReviewRange {
    write_base_files(rig);
    write_packages(rig);
    let base = commit_all(rig, "base");
    std::fs::create_dir_all(rig.project_root.join("src")).unwrap();
    std::fs::write(rig.project_root.join("src/lib.rs"), "pub fn f() {}\n").unwrap();
    let head = commit_all(rig, "add lib");
    ReviewRange { base, head }
}

fn audit_params(rig: &Rig, prompt: &str) -> Value {
    json!({
        "prompt": prompt,
        "callerKind": "primary",
        "callerSession": "ses-primary",
        "callerProviderId": "provider-primary",
        "callerDirectory": rig.project_root,
        "availableModels": ["mock/classifier", "mock/member"],
        "subscriptionKeys": []
    })
}

async fn await_consult_phase(rig: &Rig, consult_id: &str, expected: &str) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let phase = Connection::open(rig.core_store_path())
            .ok()
            .and_then(|connection| {
                connection
                    .query_row(
                        "SELECT phase FROM consult WHERE consult_id=?1",
                        [consult_id],
                        |row| row.get::<_, String>(0),
                    )
                    .ok()
            });
        if phase.as_deref() == Some(expected) {
            return;
        }
        if tokio::time::Instant::now() >= deadline {
            let role = Connection::open(rig.core_store_path())
                .ok()
                .and_then(|connection| {
                    connection
                        .query_row(
                            "SELECT consult_role,COALESCE(terminal_reason,'') FROM consult WHERE consult_id=?1",
                            [consult_id],
                            |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
                        )
                        .ok()
                });
            // The attempt ledger names the phase that stalled and why, for this
            // consult and any partition children it spawned.
            let attempts = Connection::open(rig.core_store_path())
                .ok()
                .and_then(|connection| {
                    let mut statement = connection
                        .prepare(
                            "SELECT consult_id,phase,state,COALESCE(error_json,'') FROM llm_attempt
                             WHERE consult_id=?1
                                OR consult_id IN (SELECT consult_id FROM consult WHERE parent_consult_id=?1)
                             ORDER BY created_at,attempt_n",
                        )
                        .ok()?;
                    let rows = statement
                        .query_map([consult_id], |row| {
                            Ok((
                                row.get::<_, String>(0)?,
                                row.get::<_, String>(1)?,
                                row.get::<_, String>(2)?,
                                row.get::<_, String>(3)?,
                            ))
                        })
                        .ok()?;
                    Some(rows.filter_map(Result::ok).collect::<Vec<_>>())
                });
            panic!(
                "consult did not reach {expected}: phase={phase:?} role={role:?} attempts={attempts:?}"
            );
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn consult_role(rig: &Rig, consult_id: &str) -> String {
    Connection::open(rig.core_store_path())
        .unwrap()
        .query_row(
            "SELECT consult_role FROM consult WHERE consult_id=?1",
            [consult_id],
            |row| row.get(0),
        )
        .unwrap()
}

fn child_ids(rig: &Rig, parent_id: &str) -> Vec<String> {
    let connection = Connection::open(rig.core_store_path()).unwrap();
    let mut statement = connection
        .prepare(
            "SELECT consult_id FROM consult
             WHERE parent_consult_id=?1 AND consult_role='partition_child'
             ORDER BY partition_id",
        )
        .unwrap();
    statement
        .query_map([parent_id], |row| row.get(0))
        .unwrap()
        .map(|row| row.unwrap())
        .collect()
}

/// The caller notices posted for `consult_id`: its completion items in the
/// caller's inbox.
fn notify_count(rig: &Rig, consult_id: &str) -> i64 {
    Connection::open(rig.core_store_path())
        .unwrap()
        .query_row(
            "SELECT COUNT(*) FROM inbox_item
             WHERE family='consult_completion' AND json_extract(source_json,'$.consult_id')=?1",
            [consult_id],
            |row| row.get(0),
        )
        .unwrap()
}

/// A consult completion no longer uses the legacy host notification.
async fn assert_no_legacy_parent_notice(rig: &mut Rig, _parent_id: &str) {
    assert_eq!(
        rig.host_get(|host| host.notify),
        0,
        "no legacy notify_parent effect ran"
    );
}

#[tokio::test]
#[ignore = "real daemon e2e"]
async fn oversized_audit_partitions_and_parent_notifies_once() {
    let (mut rig, _llm) = start_partition_rig("partition-oversized-e2e").await;
    let range = seed_oversized_range(&rig);
    let ack = rig
        .op("athena.consult", audit_params(&rig, &range.prompt()))
        .await;
    let parent_id = ack["consultId"].as_str().unwrap().to_string();
    await_consult_phase(&rig, &parent_id, "done").await;

    assert_eq!(consult_role(&rig, &parent_id), "partition_parent");
    let children = child_ids(&rig, &parent_id);
    assert!(
        children.len() >= 2,
        "expected at least two partition children, got {}",
        children.len()
    );
    for child_id in &children {
        assert_eq!(consult_role(&rig, child_id), "partition_child");
        // Children may complete or degrade; either is terminal for the parent rollup.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let phase = Connection::open(rig.core_store_path())
                .ok()
                .and_then(|connection| {
                    connection
                        .query_row(
                            "SELECT phase FROM consult WHERE consult_id=?1",
                            [child_id],
                            |row| row.get::<_, String>(0),
                        )
                        .ok()
                });
            if matches!(phase.as_deref(), Some("done") | Some("failed")) {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "child {child_id} not terminal: {phase:?}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(
            notify_count(&rig, child_id),
            0,
            "child {child_id} must not notify the caller"
        );
    }
    assert_eq!(notify_count(&rig, &parent_id), 1);
    assert_no_legacy_parent_notice(&mut rig, &parent_id).await;

    let view = rig
        .op("athena.get_consult", json!({ "consultId": parent_id }))
        .await;
    assert_eq!(view["role"], "partition_parent");
    assert!(view["partitionPlan"]["partitionCount"].as_u64().unwrap() >= 2);
    assert_eq!(
        view["partitionChildren"].as_array().unwrap().len(),
        children.len()
    );
    // The partitions cover exactly the files the named range changed, not the
    // README and manifests that were already in the base commit.
    let fenced = view["partitionPlan"]["partitions"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|partition| partition["fileFence"].as_array().unwrap().clone())
        .map(|path| path.as_str().unwrap().to_string())
        .collect::<std::collections::BTreeSet<_>>();
    let changed = (0..12)
        .map(|index| format!("pkg{index}/mod.rs"))
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(fenced, changed);
    let scope = view["partitionScope"].as_str().unwrap();
    assert!(
        scope.starts_with(&format!(
            "partitioned over {}, 12 files, into ",
            range.label()
        )),
        "{scope}"
    );
    assert!(rig
        .project_root
        .join(format!(
            ".cortexkit/prefrontal/task-outputs/consult-{parent_id}.md"
        ))
        .exists());
}

/// Two audits of one oversized repository stay one consult each: a range that
/// changes one small file fits, and an audit that names no range or files is
/// never split, because the size of the whole repository is not what the audit
/// asks about. Both consults run on one rig.
#[tokio::test]
#[ignore = "real daemon e2e"]
async fn small_and_unscoped_audits_stay_standalone() {
    let (mut rig, _llm) = start_partition_rig("partition-standalone-e2e").await;
    let range = seed_small_range_in_oversized_repo(&rig);

    // A small range in an oversized repository.
    let ack = rig
        .op("athena.consult", audit_params(&rig, &range.prompt()))
        .await;
    let consult_id = ack["consultId"].as_str().unwrap().to_string();
    await_consult_phase(&rig, &consult_id, "done").await;
    assert_eq!(consult_role(&rig, &consult_id), "standalone");
    assert!(child_ids(&rig, &consult_id).is_empty());
    assert_eq!(
        planning_decision(&rig, &consult_id),
        Some(("monolithic".to_string(), "below_threshold".to_string()))
    );
    let view = rig
        .op("athena.get_consult", json!({ "consultId": consult_id }))
        .await;
    let scope = view["partitionScope"].as_str().unwrap();
    assert!(
        scope.starts_with(&format!("not partitioned: {}, 1 file fits", range.label())),
        "{scope}"
    );

    // The same repository with no range or files named.
    let ack = rig
        .op(
            "athena.consult",
            audit_params(&rig, "Audit the repository for partition feasibility."),
        )
        .await;
    let consult_id = ack["consultId"].as_str().unwrap().to_string();
    await_consult_phase(&rig, &consult_id, "done").await;
    assert_eq!(consult_role(&rig, &consult_id), "standalone");
    assert!(child_ids(&rig, &consult_id).is_empty());
    assert_eq!(
        planning_decision(&rig, &consult_id),
        Some(("monolithic".to_string(), "no_scope_named".to_string()))
    );
    let view = rig
        .op("athena.get_consult", json!({ "consultId": consult_id }))
        .await;
    assert_eq!(
        view["partitionScope"],
        "not partitioned: no scope named; the gatherer selects evidence"
    );
}

/// The recorded planning outcome and, for a monolithic one, its reason.
fn planning_decision(rig: &Rig, consult_id: &str) -> Option<(String, String)> {
    Connection::open(rig.core_store_path())
        .unwrap()
        .query_row(
            "SELECT outcome_kind,COALESCE(json_extract(outcome_json,'$.assessment.reason'),'')
             FROM partition_planning_decision WHERE consult_id=?1",
            [consult_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .ok()
}

#[tokio::test]
#[ignore = "real daemon e2e"]
async fn parent_cancel_cascades_to_children() {
    let (mut rig, llm) = start_partition_rig("partition-cancel-e2e").await;
    let range = seed_oversized_range(&rig);
    // Hold children in gather by never completing LLM reads after classify.
    {
        let mut state = llm.lock().unwrap();
        state.read_response = json!({
            "messages": [],
            "lineage_state": {
                "last_run_id": "run-hang",
                "state": "running",
                "reason": "Running",
                "error": null
            }
        });
        state.status_response = json!({ "state": "running", "run_id": "run-hang" });
        state.read_text_by_prompt_fragment.clear();
        state
            .read_text_by_prompt_fragment
            .push(("Classify the request".into(), audit_classify_text(1)));
    }
    let ack = rig
        .op("athena.consult", audit_params(&rig, &range.prompt()))
        .await;
    let parent_id = ack["consultId"].as_str().unwrap().to_string();
    await_consult_phase(&rig, &parent_id, "await_children").await;
    let children = child_ids(&rig, &parent_id);
    assert!(!children.is_empty());

    let cancel = rig
        .op("athena.cancel", json!({ "consultId": parent_id }))
        .await;
    assert_eq!(cancel["state"], "canceled");
    await_consult_phase(&rig, &parent_id, "failed").await;
    for child_id in children {
        await_consult_phase(&rig, &child_id, "failed").await;
        let reason: String = Connection::open(rig.core_store_path())
            .unwrap()
            .query_row(
                "SELECT COALESCE(terminal_reason,'') FROM consult WHERE consult_id=?1",
                [&child_id],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(reason, "canceled");
    }
}

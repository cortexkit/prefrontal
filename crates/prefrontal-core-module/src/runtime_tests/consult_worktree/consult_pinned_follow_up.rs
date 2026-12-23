use crate::clock::now_ms;
use prefrontal_campaign::consult::runtime::{render_consult_member_view, seeded_envelope_from_plan_view, validated_member_request_inputs};
use prefrontal_core::consult::store::ConsultStore;
use crate::gather_evidence::snippet::snippet_token_ceiling;
#[cfg(unix)]
use crate::manager_runtime::tests::runtime;
use crate::manager_runtime::ManagerRuntime;
use crate::routing_cooldown::PanelMember;
use crate::runtime_tests::consult_worktree::consult::{
    drivable_evidence_runtime, evidence_git, evidence_test_params, include_request,
    prepare_evidence_test_repo, FakeRouteCooldownRecorder, IncludeOriginAft,
};
use prefrontal_core::consult::types::{
    ConsultCasOutcome, ConsultPhase, ConsultSnapshot, CreatePartitionChildInput,
    EvidenceRequestType, LoweringContext, MergeRoundInput, PanelRoundInput, PartitionCreateOutcome,
    PrepareLlmAttemptInput, RequestExecutionInput, RequestKind, RequestPriority, ResolvedRequest,
    ResolvedRequestKind,
};
use prefrontal_core::consult::{
    evidence_record_to_unit, lower_requests, payload_digest, LifecyclePhase, PartitionPlanningDecision,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};
use std::sync::Arc;

#[tokio::test]
async fn partition_frozen_includes_survive_creation_replay_and_restart() {
    use prefrontal_core::consult::splitter::{
        split_partition_scope, PartitionFileInput, PartitionFileStatus, PartitionScope,
        PartitionTunables, SplitterDecision, SplitterInput,
    };
    let scratch = prefrontal_test_support::ScratchDir::new("partition-frozen-includes");
    let root = scratch.path();
    let descriptor = prefrontal_core_store::dev_descriptor(
        "partition-frozen-includes", root.join("store.db").to_string_lossy(),
    );
    let make_runtime = || {
        let runtime = Arc::new(ManagerRuntime::new_with_cooldown_for_tests(
            Arc::new(prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap()),
            root.join("conn.json"), root.join("store.db"), root.to_path_buf(),
            Arc::new(FakeRouteCooldownRecorder::default()),
        ));
        runtime.campaign.consult.use_manual_drives_for_test();
        runtime.core_ctx.projects_consumer.store(Arc::new(
            crate::task_lifecycle::launch_admission::tests::SingleRootAuthority,
        ));
        let worktrees = root.join("worktrees");
        std::fs::create_dir_all(&worktrees).unwrap();
        runtime.core_ctx.worktrees.lock().unwrap().root = Some(worktrees.to_string_lossy().into_owned());
        runtime
    };
    let runtime = make_runtime();
    let repo = prepare_evidence_test_repo(&runtime, "partition-frozen").canonicalize().unwrap();
    let paths = vec!["src/one.rs".to_string(), "src/two.rs".to_string()];
    std::fs::create_dir_all(repo.join("src")).unwrap();
    for path in &paths {
        std::fs::write(repo.join(path), "pub fn reviewed() {}\n").unwrap();
    }
    std::fs::write(repo.join(".gitignore"), "private/\n").unwrap();
    evidence_git(&repo, &["add", "."]);
    evidence_git(&repo, &["commit", "-qm", "pin partition sources"]);
    let pin = evidence_git(&repo, &["rev-parse", "HEAD"]);
    let include_path = "private/design.md";
    let frozen_text = "# Design intent\nEvery partition must review the frozen design.\n";
    let digest = format!("{:x}", Sha256::digest(frozen_text.as_bytes()));
    std::fs::create_dir_all(repo.join("private")).unwrap();
    std::fs::write(repo.join(include_path), frozen_text).unwrap();
    let mut params = evidence_test_params(&runtime, &repo, "Review the supplied evidence");
    params["evidence"] = json!({"ref":pin, "include":[include_path]});
    let ack = runtime.campaign.athena_consult_op(runtime.owned_campaign_ports(), params).await.unwrap();
    let id = ack["consultId"].as_str().unwrap().to_string();

    let plan_json = json!({"schema": 1, "class": "AUDIT", "evidence_mode": "shared",
        "execution_mode": "vocabulary-restricted", "gather": false,
        "panel_spec": {"size": 2, "iq_floor": 0, "diversity": "family", "class": "AUDIT"}});
    let qualified = json!({"requestedPlan": plan_json, "executedPlan": plan_json,
        "requestedPanelOfOne": false, "clamps": []});
    {
        let connection = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
        connection.execute("UPDATE consult SET classified_plan_json=?2 WHERE consult_id=?1",
            rusqlite::params![id, qualified.to_string()]).unwrap();
        connection.execute("INSERT INTO classify_attempt (consult_id,plan_json,failure_json,applied_default,attempt_id,created_at) VALUES (?1,?2,NULL,0,?3,?4)",
            rusqlite::params![id, qualified["executedPlan"].to_string(), format!("classify-{id}"), now_ms()]).unwrap();
    }
    let SplitterDecision::Promoted(plan) = split_partition_scope(&SplitterInput {
        scope: PartitionScope::FileList { paths: paths.clone() },
        files: paths.iter().map(|path| PartitionFileInput {
            path: path.clone(), status: PartitionFileStatus::Modified,
            estimated_input_tokens: 80, content_identity: format!("blob:{path}"),
        }).collect(),
        changed_file_edges: Vec::new(), path_families: Vec::new(), must_links: Vec::new(),
        smallest_usable_capacity_tokens: 100,
        tunables: PartitionTunables { partition_threshold: 0.5, max_partitions: 2,
            max_files_per_partition: 1, max_estimated_input_tokens: 100 },
    }).unwrap() else { panic!("fixture must promote") };
    assert_eq!(plan.partitions.len(), 2);
    runtime.store.record_partition_planning_decision(&id,
        &PartitionPlanningDecision::Promoted { plan: plan.clone() }, now_ms()).unwrap();
    let parent = runtime.store.get_consult_snapshot(&id).unwrap().unwrap();
    runtime.store.promote_to_partition_parent(&id, parent.consult.phase_epoch, now_ms()).unwrap();
    let parent = runtime.store.get_consult_snapshot(&id).unwrap().unwrap();
    let envelope = seeded_envelope_from_plan_view(parent.plan_view.as_ref().unwrap(), &plan.plan_digest).unwrap();
    let input = |partition: &prefrontal_core::consult::splitter::PartitionSpecV1| CreatePartitionChildInput {
        parent_consult_id: id.clone(), partition_id: partition.partition_id,
        generation: partition.generation, envelope: envelope.clone(),
    };
    let PartitionCreateOutcome::Created(first) = runtime.store.create_partition_child(&input(&plan.partitions[0]), now_ms()).unwrap()
        else { panic!("first partition must be new") };
    let before_restart = runtime.store.list_consult_evidence(&first.consult.consult_id, None).unwrap();
    assert_eq!(before_restart.len(), 1, "partition creation must publish the frozen include atomically");
    std::fs::write(repo.join(include_path), "changed after freezing\n").unwrap();
    std::fs::remove_file(repo.join(include_path)).unwrap();
    drop(runtime);

    // Resume a parent interrupted between child creations: replay the first child
    // and create the remaining child without reading the vanished live include.
    let runtime = make_runtime();
    let parent = runtime.store.get_consult_snapshot(&id).unwrap().unwrap();
    let parent_evidence = runtime.store.list_consult_evidence(&id, None).unwrap();
    assert_eq!(parent_evidence.len(), 1);
    let members: Vec<Option<PanelMember>> = serde_json::from_value(json!([
        {"routeKey":"mock/member", "promptParams":{}},
        {"routeKey":"mock/alternate", "promptParams":{}},
    ])).unwrap();
    let client = IncludeOriginAft { root: repo.clone(), symbol_path: repo.join(include_path), calls: Default::default() };
    let mut prompts_checked = 0;
    for (index, partition) in plan.partitions.iter().enumerate() {
        let outcome = runtime.store.create_partition_child(&input(partition), now_ms()).unwrap();
        let child = match (index, outcome) {
            (0, PartitionCreateOutcome::Existing(child)) | (1, PartitionCreateOutcome::Created(child)) => child,
            _ => panic!("restart must replay the first child and create the remaining child"),
        };
        assert_eq!(child.consult.evidence_includes_json, parent.consult.evidence_includes_json);
        let stored = runtime.store.list_consult_evidence(&child.consult.consult_id, None).unwrap();
        assert_eq!(stored.len(), 1, "creation replay must not duplicate includes");
        if index == 0 { assert_eq!(stored, before_restart); }
        assert_eq!(stored[0].unit_json, parent_evidence[0].unit_json);
        assert_eq!(stored[0].source_fingerprint, parent_evidence[0].source_fingerprint);
        assert_eq!(stored[0].unit_seq, parent_evidence[0].unit_seq);
        let next: i64 = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap().query_row(
            "SELECT next_unit_seq FROM consult WHERE consult_id=?1", [&child.consult.consult_id], |row| row.get(0),
        ).unwrap();
        assert!(next > stored[0].unit_seq, "gathered evidence must not reuse the copied sequence");
        let panel = PanelRoundInput {
            consult_id: child.consult.consult_id.clone(), round: 0,
            panel_json: serde_json::to_string(&members).unwrap(), runner_up_json: "[]".into(),
            admission_snapshot_ref: "partition-include-test".into(), shortfall_json: None, selection_meta_json: None,
        };
        assert!(matches!(runtime.store.enter_fanout(ConsultPhase::Gather, child.consult.phase_epoch, &panel, now_ms()).unwrap(), ConsultCasOutcome::Applied { .. }));
        let snapshot = runtime.store.get_consult_snapshot(&child.consult.consult_id).unwrap().unwrap();
        for (slot, member) in members.iter().enumerate() {
            let attempt = runtime.campaign.prepare_member_attempt(runtime.owned_campaign_ports(), &snapshot, slot, member.as_ref().unwrap(), None, 1, true).await.unwrap();
            let payload: Value = serde_json::from_str(&attempt.send_payload_json).unwrap();
            let prompt = payload["prompt"].as_str().unwrap();
            assert!(prompt.contains(frozen_text), "partition {} seat {slot}: {prompt}", partition.partition_id);
            assert!(prompt.contains(&format!("include `{include_path}` | sha256 `{digest}` | bytes: {} | placed: whole", frozen_text.len())), "{prompt}");
            prompts_checked += 1;
        }
        let evidence_root = runtime.campaign.evidence_read_root(runtime.campaign_ports(), &snapshot.consult).await.unwrap();
        let read = include_request(ResolvedRequestKind::Read { path: include_path.into(), start_line: 1, end_line: 100 });
        let drafts = runtime.campaign.execute_deterministic_request_with_client(runtime.campaign_ports(), &snapshot, &read, &evidence_root, &client).await.unwrap();
        let unit: Value = serde_json::from_str(&drafts[0].unit_json).unwrap();
        assert_eq!(unit["sourceSha256"], digest);
        assert_eq!(unit["gatheredAtGitHead"], pin);
        assert_eq!(unit["source"]["tool"], "frozen_include");
        assert_eq!(unit["text"], "1: # Design intent\n2: Every partition must review the frozen design.\n");
    }
    assert_eq!(prompts_checked, 4);
    assert!(client.calls.lock().unwrap().is_empty(), "pinned includes must not fall back to live AFT reads");
}

// Uses a Unix file symlink as the non-regular Git entry.
#[cfg(unix)]
#[test]
fn pinned_follow_up_reads_distinguish_absent_paths_from_non_regular_entries() {
    let runtime = runtime();
    let repo = prepare_evidence_test_repo(&runtime, "pinned-read-refusals");
    std::fs::create_dir_all(repo.join("directory")).unwrap();
    std::fs::write(repo.join("directory/file.rs"), "pub fn pinned() {}\n").unwrap();
    std::os::unix::fs::symlink("directory/file.rs", repo.join("link.rs")).unwrap();
    evidence_git(&repo, &["add", "directory", "link.rs"]);
    let base = evidence_git(&repo, &["rev-parse", "HEAD"]);
    evidence_git(&repo, &["update-index", "--add", "--cacheinfo", "160000", &base, "submodule"]);
    evidence_git(&repo, &["commit", "-qm", "pinned non-regular entries"]);
    let pin = evidence_git(&repo, &["rev-parse", "HEAD"]);
    std::fs::write(repo.join("later.rs"), "pub fn added_later() {}\n").unwrap();
    evidence_git(&repo, &["add", "later.rs"]);
    evidence_git(&repo, &["commit", "-qm", "file added after the pin"]);

    for (path, case) in [
        ("later.rs", "not in the repository at the pinned commit"),
        ("directory/missing.rs", "not in the repository at the pinned commit"),
        ("directory", "is a directory, symlink or submodule"),
        ("link.rs", "is a directory, symlink or submodule"),
        ("submodule", "is a directory, symlink or submodule"),
    ] {
        let error = crate::consult::pinned_follow_up::execute(
            &repo,
            &pin,
            &ResolvedRequestKind::Read { path: path.into(), start_line: 1, end_line: 10 },
            2_000,
            "",
        ).unwrap_err();
        assert!(error.contains(case), "{path}: {error}");
        assert!(error.contains(&pin), "{error}");
        assert_eq!(error.contains("not a regular file"), case == "is a directory, symlink or submodule", "{error}");
    }
}

#[tokio::test]
async fn pinned_ignored_and_untracked_includes_use_frozen_bytes_for_panel_follow_ups() {
    let runtime = drivable_evidence_runtime();
    let repo = prepare_evidence_test_repo(&runtime, "pinned-frozen-includes")
        .canonicalize()
        .unwrap();
    std::fs::write(repo.join(".gitignore"), "private/\n").unwrap();
    std::fs::write(repo.join("tracked.rs"), "pub fn frozen_symbol() { PINNED(); }\n").unwrap();
    evidence_git(&repo, &["add", "."]);
    evidence_git(&repo, &["commit", "-qm", "pin tracked source"]);
    evidence_git(&repo, &["tag", "review/source-seal"]);
    let pin = evidence_git(&repo, &["rev-parse", "HEAD"]);
    std::fs::create_dir_all(repo.join("private")).unwrap();
    let files = [
        ("private/ignored.rs", "// frozen ignored\npub fn frozen_symbol() { IGNORED(); }\n// end\n"),
        ("untracked.rs", "// frozen untracked\npub fn frozen_symbol() { UNTRACKED(); }\n// end\n"),
    ];
    for (path, text) in files {
        std::fs::write(repo.join(path), text).unwrap();
    }
    let mut params = evidence_test_params(&runtime, &repo, "Review the supplied evidence");
    params["evidence"] = json!({"ref":"review/source-seal", "include":[files[0].0, files[1].0, "tracked.rs"]});
    let ack = runtime.campaign.athena_consult_op(runtime.owned_campaign_ports(), params).await.unwrap();
    let snapshot = runtime.store.get_consult_snapshot(ack["consultId"].as_str().unwrap()).unwrap().unwrap();
    let stored = runtime.store.list_consult_evidence(&snapshot.consult.consult_id, None).unwrap();
    let units = stored.iter().map(evidence_record_to_unit).collect::<Result<Vec<_>, _>>().unwrap();
    let header = render_consult_member_view(&snapshot.consult, &units, 0, &repo).package;
    for (path, text) in files {
        let digest = format!("{:x}", Sha256::digest(text.as_bytes()));
        assert!(header.contains(&format!("include `{path}` | sha256 `{digest}` | bytes: {} | placed: whole", text.len())), "{header}");
        std::fs::write(repo.join(path), "pub fn live_only() {}\n").unwrap();
    }
    std::fs::remove_file(repo.join(files[1].0)).unwrap();
    std::fs::write(repo.join("tracked.rs"), "pub fn live_only() {}\n").unwrap();
    // Materialize only after the live files have changed or disappeared.
    let root = runtime.campaign.evidence_read_root(runtime.campaign_ports(), &snapshot.consult).await.unwrap();
    let client = IncludeOriginAft { root: repo.clone(), symbol_path: repo.join(files[0].0), calls: Default::default() };
    for (path, text) in files {
        for requested_path in [path.to_string(), repo.join(path).to_string_lossy().into_owned()] {
            let read = lower_specimen(&repo, crate::consult::pinned_follow_up::submittable_request(
                "read", json!({"path":requested_path,"start_line":1,"end_line":100}),
            ));
            let drafts = runtime.campaign.execute_deterministic_request_with_client(runtime.campaign_ports(), &snapshot, &read, &root, &client).await.unwrap();
            let unit: Value = serde_json::from_str(&drafts[0].unit_json).unwrap();
            assert_eq!(unit["sourceSha256"], format!("{:x}", Sha256::digest(text.as_bytes())));
            assert_eq!(unit["fileTotalLines"], 3);
            assert_eq!(unit["complete"], true);
            assert_eq!(unit["text"], text.lines().enumerate().map(|(n, line)| format!("{}: {line}\n", n + 1)).collect::<String>());
            assert_eq!(unit["gatheredAtGitHead"], pin);
        }
        for lane in ["lexical", "regex"] {
            let query = if lane == "regex" { "pub fn frozen_[a-z]+" } else { "frozen_symbol" };
            let search = lower_specimen(&repo, crate::consult::pinned_follow_up::submittable_request(
                "search", json!({"lane":lane,"query":query,"path_filter":path,"offset":0}),
            ));
            let drafts = runtime.campaign.execute_deterministic_request_with_client(runtime.campaign_ports(), &snapshot, &search, &root, &client).await.unwrap();
            let unit: Value = serde_json::from_str(&drafts[0].unit_json).unwrap();
            assert_eq!(unit["hitCount"], 1);
            assert!(unit["laneStatus"].as_str().unwrap().contains(text.lines().nth(1).unwrap()));
            assert_eq!(unit["source"]["args"]["bodyContinuation"]["address"]["path"], path);
        }
        let symbol = lower_specimen(&repo, crate::consult::pinned_follow_up::submittable_request(
            "follow_symbol", json!({"path":path,"symbol":"frozen_symbol"}),
        ));
        let drafts = runtime.campaign.execute_deterministic_request_with_client(runtime.campaign_ports(), &snapshot, &symbol, &root, &client).await.unwrap();
        let unit: Value = serde_json::from_str(&drafts[0].unit_json).unwrap();
        let text = unit["laneStatus"].as_str().unwrap();
        assert!(text.contains("IGNORED()") && text.contains("UNTRACKED()") && text.contains("PINNED()"), "{text}");
        assert!(!text.contains("live_only"));
    }
    let search = lower_specimen(&repo, crate::consult::pinned_follow_up::submittable_request(
        "search", json!({"lane":"lexical","query":"frozen_symbol","path_filter":null,"offset":0}),
    ));
    let drafts = runtime.campaign.execute_deterministic_request_with_client(runtime.campaign_ports(), &snapshot, &search, &root, &client).await.unwrap();
    let unit: Value = serde_json::from_str(&drafts[0].unit_json).unwrap();
    assert_eq!(unit["hitCount"], 3, "tracked includes must not duplicate pinned hits");
    let read = include_request(ResolvedRequestKind::Read { path: "tracked.rs".into(), start_line: 1, end_line: 100 });
    let drafts = runtime.campaign.execute_deterministic_request_with_client(runtime.campaign_ports(), &snapshot, &read, &root, &client).await.unwrap();
    assert!(drafts[0].unit_json.contains("PINNED()"));
    assert!(!drafts[0].unit_json.contains("live_only"));
    assert!(client.calls.lock().unwrap().is_empty(), "pinned follow-ups must not read live origins through AFT");
}

async fn pinned_request_fixture(
    label: &str,
) -> (Arc<ManagerRuntime>, ConsultSnapshot, PathBuf, PathBuf) {
    let runtime = drivable_evidence_runtime();
    let repo = prepare_evidence_test_repo(&runtime, label)
        .canonicalize()
        .unwrap();
    std::fs::create_dir_all(repo.join("crates/bridge")).unwrap();
    let mut ledger = (1..=950)
        .map(|n| format!("// ledger {n}: 雪 \\\"{}\\\"\n", "quoted 雪 ".repeat(30)))
        .collect::<Vec<_>>();
    ledger[809] = "pub fn reset_lineage() {\n".into();
    ledger[810] = "    pinned_transition();\n".into();
    ledger[811] = "}\n".into();
    std::fs::write(repo.join("crates/ledger.rs"), ledger.concat()).unwrap();
    let mut shim = vec!["// shim\n"; 500];
    shim[0] = "pub struct Journal;\n";
    shim[338] = "pub fn raw_history() { PINNED_BODY(); }\n";
    shim[471] = "fn restore() {}\n";
    std::fs::write(repo.join("crates/bridge/shim.rs"), shim.concat()).unwrap();
    let mut reader = vec!["// reader\n"; 1065];
    reader[1004] = "pub fn history_raw() { pinned_history(); }\n";
    std::fs::write(repo.join("crates/opencode.rs"), reader.concat()).unwrap();
    evidence_git(&repo, &["add", "crates"]);
    evidence_git(&repo, &["commit", "-qm", "pinned follow-up specimen"]);
    let pin = evidence_git(&repo, &["rev-parse", "HEAD"]);
    std::fs::write(
        repo.join("crates/ledger.rs"),
        "pub fn reset_lineage() { LIVE_ONLY(); }\n",
    )
    .unwrap();
    std::fs::write(
        repo.join("crates/bridge/shim.rs"),
        "pub fn raw_history() { LIVE_ONLY(); }\nfn live_caller() { raw_history(); }\n",
    )
    .unwrap();
    let mut params = evidence_test_params(
        &runtime,
        &repo,
        "Review ledger transitions and native adapter ownership",
    );
    params["evidence"] = json!({"ref":pin});
    let ack = runtime.campaign.athena_consult_op(runtime.owned_campaign_ports(), params).await.unwrap();
    let snapshot = runtime
        .store
        .get_consult_snapshot(ack["consultId"].as_str().unwrap())
        .unwrap()
        .unwrap();
    let root = runtime.campaign.evidence_read_root(runtime.campaign_ports(), &snapshot.consult).await.unwrap();
    (runtime, snapshot, repo, root)
}

fn lower_specimen(repo: &Path, raw: Value) -> ResolvedRequest {
    let verdict = prefrontal_core::consult::MemberVerdictRecord {
        attempt_id: "specimen".into(),
        member_key: "slot0:member".into(),
        round: 0,
        verdict_json: json!({"verdict_status":"need_more_context","requests":[raw]}).to_string(),
        based_on: 0,
        ingest_flags_json: "{}".into(),
    };
    let (inputs, rejected) = validated_member_request_inputs(&[&verdict]);
    assert!(rejected.is_empty(), "{rejected:?}");
    let mut lowered = lower_requests(
        &inputs,
        &LoweringContext {
            repository_root: repo.to_string_lossy().into_owned(),
            resolved_scope: repo.to_string_lossy().into_owned(),
        },
    );
    assert!(lowered.rejections.is_empty(), "{:?}", lowered.rejections);
    lowered.requests.remove(0)
}

async fn persist_specimen_requests(
    runtime: &ManagerRuntime,
    snapshot: &ConsultSnapshot,
    requests: &[ResolvedRequest],
) -> ConsultSnapshot {
    let id = &snapshot.consult.consult_id;
    let panel = PanelRoundInput {
        consult_id: id.clone(),
        round: 0,
        panel_json: "[]".into(),
        runner_up_json: "[]".into(),
        admission_snapshot_ref: "pinned-specimen".into(),
        shortfall_json: None,
        selection_meta_json: None,
    };
    let ConsultCasOutcome::Applied { phase_epoch } = runtime
        .store
        .enter_fanout(
            ConsultPhase::Classify,
            snapshot.consult.phase_epoch,
            &panel,
            now_ms(),
        )
        .unwrap()
    else {
        panic!("fanout")
    };
    let merge = MergeRoundInput {
        consult_id: id.clone(),
        round: 0,
        resolved_requests_json: serde_json::to_string(requests).unwrap(),
        budget_json: "{}".into(),
        requests: requests
            .iter()
            .map(|request| RequestExecutionInput {
                request_key: request.key.clone(),
                kind: RequestKind::Deterministic,
            })
            .collect(),
    };
    assert!(matches!(
        runtime
            .store
            .enter_merge(ConsultPhase::Fanout, phase_epoch, &merge, now_ms())
            .unwrap(),
        ConsultCasOutcome::Applied { .. }
    ));
    for _ in requests {
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        assert!(runtime.campaign.drive_consult_merge(Arc::new(runtime.clone()).owned_campaign_ports(), &snapshot).await.unwrap());
    }
    runtime.store.get_consult_snapshot(id).unwrap().unwrap()
}

#[tokio::test]
async fn pinned_member_contract_advertises_only_executable_forms() {
    let (runtime, snapshot, repo, root) = pinned_request_fixture("pinned-manifest").await;
    let manifest = crate::consult::pinned_follow_up::capabilities(22_500);
    for mut form in manifest["forms"].as_array().unwrap().clone() {
        form["priority"] = json!("blocking");
        if form["type"] == "git" {
            form["address"]["path"] = json!("crates/bridge/shim.rs");
        }
        let request = lower_specimen(&repo, form);
        let drafts = runtime
            .execute_deterministic_request(&snapshot, &request, &root)
            .await
            .unwrap();
        assert!(!drafts.is_empty());
        assert!(drafts.iter().all(|draft| draft
            .unit_json
            .contains(snapshot.consult.evidence_head_sha.as_ref().unwrap())));
    }
    assert_eq!(manifest["effectiveUnitByteLimit"], 22_500);
    let payload = prepare_pinned_panel_payload(&runtime, &snapshot);
    assert!(payload.contains("effectiveUnitByteLimit") && payload.contains("pinned_git_objects"));
    assert!(payload.contains("path_filter"));
    assert!(payload.contains("these are the only executable forms"));
    assert!(payload.contains("serialized evidence-unit UTF-8 bytes"));
}

fn prepare_pinned_panel_payload(runtime: &Arc<ManagerRuntime>, snapshot: &ConsultSnapshot) -> String {
    runtime.store.record_executable_plan(&snapshot.consult.consult_id,snapshot.consult.phase_epoch,&json!({"schema":1,"class":"AUDIT","evidence_mode":"shared","execution_mode":"vocabulary-restricted","gather":false,"panel_spec":{"size":1,"diversity":"family","class":"AUDIT"}}).to_string(),now_ms()).unwrap();
    let member:PanelMember = serde_json::from_value(json!({"routeKey":"mock/member","promptParams":{},"contextWindow":1000000,"maxOutputTokens":64000})).unwrap();
    let panel = PanelRoundInput {
        consult_id: snapshot.consult.consult_id.clone(),
        round: 0,
        panel_json: json!([member]).to_string(),
        runner_up_json: "[]".into(),
        admission_snapshot_ref: "contract-preparation".into(),
        shortfall_json: None,
        selection_meta_json: None,
    };
    runtime
        .store
        .enter_fanout(
            ConsultPhase::Classify,
            snapshot.consult.phase_epoch,
            &panel,
            now_ms(),
        )
        .unwrap();
    let snapshot = runtime
        .store
        .get_consult_snapshot(&snapshot.consult.consult_id)
        .unwrap()
        .unwrap();
    futures_util::FutureExt::now_or_never(runtime
        .campaign.prepare_member_attempt(runtime.owned_campaign_ports(), &snapshot, 0, &member, None, 1, true))
        .expect("fixture catalog is ready")
        .unwrap()
        .send_payload_json
}

#[tokio::test]
async fn pinned_follow_symbol_resolves_real_path_without_prose_candidates() {
    let (runtime, snapshot, repo, root) = pinned_request_fixture("pinned-symbol-address").await;
    for raw in [
        json!({"type":"follow_symbol","target":"crates/ledger.rs:TagLedger::reset_lineage","scope":"ledger transition implementation and replay behavior","priority":"blocking"}),
        json!({"type":"follow_symbol","address":{"path":"crates/ledger.rs","symbol":"reset_lineage"},"priority":"blocking"}),
    ] {
        let request = lower_specimen(&repo, raw);
        assert!(
            matches!(&request.kind,ResolvedRequestKind::Symbol {symbol,path,..} if symbol == "reset_lineage" && Path::new(path).ends_with("crates/ledger.rs"))
        );
        let drafts = runtime
            .execute_deterministic_request(&snapshot, &request, &root)
            .await
            .unwrap();
        assert!(drafts[0].unit_json.contains(":810:pub fn reset_lineage()"));
        assert!(!drafts[0].unit_json.contains("LIVE_ONLY"));
    }
}

#[tokio::test]
async fn pinned_structural_fallback_never_reads_moved_live_tree() {
    let (runtime, snapshot, repo, root) = pinned_request_fixture("pinned-structural").await;
    let request = lower_specimen(
        &repo,
        json!({"type":"callgraph","target":"crates/bridge/shim.rs:Journal","priority":"blocking"}),
    );
    let error = runtime
        .execute_deterministic_request(&snapshot, &request, &root)
        .await
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("unsupported_pinned_kind") && error.contains("Supported alternative"),
        "{error}"
    );
    assert!(!error.contains("live_caller"));
    let fallback = lower_specimen(
        &repo,
        json!({"type":"search","address":{"lane":"lexical","query":"raw_history","path_filter":"crates"},"priority":"blocking"}),
    );
    let drafts = runtime
        .execute_deterministic_request(&snapshot, &fallback, &root)
        .await
        .unwrap();
    assert!(drafts[0].unit_json.contains("PINNED_BODY"));
    assert!(
        !drafts[0].unit_json.contains("LIVE_ONLY") && !drafts[0].unit_json.contains("live_caller")
    );
}

#[tokio::test]
async fn pinned_lexical_searches_use_deterministic_round_capacity() {
    let (runtime, snapshot, repo, _) = pinned_request_fixture("pinned-capacity").await;
    let requests = ["raw_history","reset_lineage","restore"].into_iter().enumerate().map(|(ordinal,query)| {
        let mut request = lower_specimen(&repo,json!({"type":"search","address":{"lane":"lexical","query":query,"path_filter":"crates"},"priority":"blocking"}));
        request.contributions[0].ordinal = ordinal as u32;
        request
    }).collect::<Vec<_>>();
    let arbitration =
        prefrontal_core::consult::requests::arbitrate_requests_at(&requests, &[], 12, true);
    assert_eq!(arbitration.granted.len(), 3);
    assert_eq!(
        prefrontal_core::consult::requests::arbitrate_requests_at(&requests, &[], 12, false)
            .granted
            .len(),
        1
    );
    let snapshot = persist_specimen_requests(&runtime, &snapshot, &arbitration.granted).await;
    let outcomes = runtime.campaign.follow_up_outcomes(runtime.campaign_ports(), &snapshot).unwrap();
    assert_eq!(outcomes.len(), 3);
    assert!(outcomes.iter().all(|outcome| !outcome.unit_ids.is_empty()));
    assert!(snapshot
        .attempts
        .iter()
        .all(|attempt| attempt.phase != ConsultPhase::Merge));
}

#[tokio::test]
async fn search_path_scope_is_not_a_lane() {
    let (runtime, snapshot, repo, root) = pinned_request_fixture("search").await;
    let request = lower_specimen(
        &repo,
        json!({"type":"search","target":"raw_history","scope":"crates","priority":"blocking"}),
    );
    assert!(
        matches!(&request.kind,ResolvedRequestKind::Search {lane,path_filter:Some(path),..} if lane == "lexical" && prefrontal_process::paths_equal(Path::new(path), &repo.join("crates")))
    );
    let drafts = runtime
        .execute_deterministic_request(&snapshot, &request, &root)
        .await
        .unwrap();
    assert!(drafts[0].unit_json.contains("PINNED_BODY"));
}

#[tokio::test]
async fn pinned_oversized_ledger_read_pages_without_losing_requested_lines() {
    let (runtime, snapshot, repo, _) = pinned_request_fixture("pinned-ledger-pages").await;
    let pin = snapshot.consult.evidence_head_sha.as_ref().unwrap();
    let source = evidence_git(&repo, &["show", &format!("{pin}:crates/ledger.rs")]);
    let expected = source
        .lines()
        .enumerate()
        .skip(396)
        .take(504)
        .map(|(n, line)| format!("{}: {line}\n", n + 1))
        .collect::<String>();
    let mut request = lower_specimen(
        &repo,
        json!({"type":"read","address":{"path":"crates/ledger.rs","start_line":397,"end_line":900},"priority":"blocking","max_tokens":7500}),
    );
    let mut collected = String::new();
    let mut page_count = 0;
    let mut next_start = 397;
    loop {
        let drafts =
            crate::consult::pinned_follow_up::execute(&repo, pin, &request.kind, 7500, "").unwrap();
        assert_eq!(drafts.len(), 1);
        let draft = &drafts[0];
        assert!(draft.unit_json.len() <= 22_500);
        let unit: Value = serde_json::from_str(&draft.unit_json).unwrap();
        assert_eq!(unit["startLine"], next_start);
        assert_eq!(unit["complete"], false);
        assert_eq!(unit["gatheredAtGitHead"], pin.as_str());
        assert_eq!(
            unit["omittedLineRanges"][0],
            json!({"startLine":1,"endLine":next_start-1})
        );
        let end = unit["endLine"].as_u64().unwrap() as u32;
        assert_eq!(
            unit["omittedLineRanges"][1],
            json!({"startLine":end+1,"endLine":950})
        );
        collected.push_str(unit["text"].as_str().unwrap());
        page_count += 1;
        assert!(page_count < 100);
        let next = unit["source"]["args"]["continuation"].clone();
        if next.is_null() {
            assert_eq!(end, 900);
            break;
        }
        assert_eq!(next["address"]["start_line"], end + 1);
        assert_eq!(next["address"]["end_line"], 900);
        next_start = end + 1;
        // Adding the next requested line to the same page must exceed the wire budget.
        let mut larger = unit.clone();
        larger["text"] = json!(format!(
            "{}{}: {}\n",
            unit["text"].as_str().unwrap(),
            end + 1,
            source.lines().nth(end as usize).unwrap()
        ));
        larger["endLine"] = json!(end + 1);
        larger["source"]["args"]["endLine"] = json!(end + 1);
        larger["source"]["args"]["continuation"]["address"]["start_line"] = json!(end + 2);
        larger["omittedLineRanges"][1]["startLine"] = json!(end + 2);
        assert!(serde_json::to_string(&larger).unwrap().len() > 22_500);
        request = lower_specimen(&repo, next);
    }
    assert!(page_count > 1);
    assert_eq!(collected, expected);
    let snapshot = persist_specimen_requests(&runtime,&snapshot,&[lower_specimen(&repo,json!({"type":"read","address":{"path":"crates/ledger.rs","start_line":397,"end_line":900},"priority":"blocking","max_tokens":7500}))]).await;
    let units = runtime
        .store
        .list_consult_evidence(&snapshot.consult.consult_id, None)
        .unwrap();
    let pages = units
        .iter()
        .filter(|unit| unit.kind == "snippet")
        .collect::<Vec<_>>();
    assert!(
        pages.len() > 1,
        "the runtime must schedule continuations without a fresh model round"
    );
    assert!(pages.iter().all(|unit| unit.unit_json.len() <= 22_500));
}

#[tokio::test]
async fn pinned_page_budget_measures_serialized_bytes_at_boundary_and_low_headroom() {
    let (_runtime, snapshot, repo, _) = pinned_request_fixture("pinned-budget-boundary").await;
    let path = "crates/boundary.rs";
    std::fs::write(repo.join(path), "x\n").unwrap();
    evidence_git(&repo, &["add", path]);
    evidence_git(&repo, &["commit", "-qm", "boundary seed"]);
    let pin = evidence_git(&repo, &["rev-parse", "HEAD"]);
    let kind = ResolvedRequestKind::Read {
        path: path.into(),
        start_line: 1,
        end_line: 1,
    };
    let base = crate::consult::pinned_follow_up::execute(&repo, &pin, &kind, 7500, "").unwrap()[0]
        .unit_json
        .len();
    for extra in [0, 1] {
        std::fs::write(
            repo.join(path),
            format!("{}\n", "x".repeat(1 + 22_500 - base + extra)),
        )
        .unwrap();
        evidence_git(&repo, &["add", path]);
        evidence_git(&repo, &["commit", "-qm", "wire boundary"]);
        let pin = evidence_git(&repo, &["rev-parse", "HEAD"]);
        let unrestricted =
            crate::consult::pinned_follow_up::execute(&repo, &pin, &kind, 20_000, "").unwrap();
        assert_eq!(unrestricted[0].unit_json.len(), 22_500 + extra);
        let result = crate::consult::pinned_follow_up::execute(&repo, &pin, &kind, 7500, "");
        if extra == 0 {
            assert_eq!(result.unwrap()[0].unit_json.len(), 22_500);
        } else {
            let draft = result.unwrap().remove(0);
            assert!(draft.unit_json.len() <= 22_500);
            let unit: Value = serde_json::from_str(&draft.unit_json).unwrap();
            assert_eq!(unit["truncated"], true);
            assert_eq!(unit["complete"], false);
            assert!(unit["text"].as_str().unwrap().contains("[line truncated; the full line is "));
        }
        assert!(
            crate::consult::pinned_follow_up::execute(&repo, &pin, &kind, 10, "")
                .unwrap_err()
                .contains("page_metadata_exceeds_budget")
        );
    }
    assert!(snapshot.consult.evidence_ref.is_some());
}

#[tokio::test]
async fn pinned_search_definition_expansion_supplies_body_at_same_sha() {
    let (runtime, snapshot, repo, root) = pinned_request_fixture("pinned-search-body").await;
    let search = lower_specimen(
        &repo,
        json!({"type":"search","address":{"lane":"lexical","query":"reset_lineage","path_filter":"crates/ledger.rs"},"priority":"blocking"}),
    );
    let drafts = runtime
        .execute_deterministic_request(&snapshot, &search, &root)
        .await
        .unwrap();
    let unit: Value = serde_json::from_str(&drafts[0].unit_json).unwrap();
    let body = lower_specimen(&repo, unit["source"]["args"]["bodyContinuation"].clone());
    let drafts = runtime
        .execute_deterministic_request(&snapshot, &body, &root)
        .await
        .unwrap();
    assert!(drafts
        .iter()
        .any(|draft| draft.unit_json.contains("pinned_transition")));
    assert!(drafts.iter().all(|draft| draft
        .unit_json
        .contains(snapshot.consult.evidence_head_sha.as_ref().unwrap())
        && !draft.unit_json.contains("LIVE_ONLY")));
}

#[tokio::test]
async fn pinned_low_package_headroom_keeps_a_schedulable_gap_without_overflow() {
    let (runtime, snapshot, repo, root) = pinned_request_fixture("pinned-low-headroom").await;
    let panel = PanelRoundInput {consult_id:snapshot.consult.consult_id.clone(),round:0,
        panel_json:json!([{"routeKey":"mock/member","promptParams":{},"contextWindow":100000,"maxOutputTokens":64000}]).to_string(),
        runner_up_json:"[]".into(),admission_snapshot_ref:"low-headroom".into(),shortfall_json:None,selection_meta_json:None};
    assert!(matches!(
        runtime
            .store
            .enter_fanout(
                ConsultPhase::Classify,
                snapshot.consult.phase_epoch,
                &panel,
                now_ms()
            )
            .unwrap(),
        ConsultCasOutcome::Applied { .. }
    ));
    let snapshot = runtime
        .store
        .get_consult_snapshot(&snapshot.consult.consult_id)
        .unwrap()
        .unwrap();
    let remaining = runtime
        .campaign.remaining_consult_package_budget(runtime.campaign_ports(), &snapshot, &root)
        .unwrap();
    let request = lower_specimen(
        &repo,
        json!({"type":"read","address":{"path":"crates/ledger.rs","start_line":397,"end_line":900},"priority":"blocking","max_tokens":7500}),
    );
    let drafts = runtime
        .execute_deterministic_request(&snapshot, &request, &root)
        .await
        .unwrap();
    assert!(
        drafts
            .iter()
            .map(|draft| draft.unit_json.len())
            .sum::<usize>()
            <= remaining * 3
    );
    assert!(drafts.iter().all(|draft| draft.unit_json.len()
        <= snippet_token_ceiling(remaining, Some(7500)).min(remaining) * 3));
    let last: Value = serde_json::from_str(&drafts.last().unwrap().unit_json).unwrap();
    assert!(!last["source"]["args"]["continuation"].is_null());
    assert!(last["endLine"].as_u64().unwrap() < 900);
}

#[tokio::test]
async fn pinned_search_hits_page_with_exact_omissions() {
    let (_runtime, snapshot, repo, _) = pinned_request_fixture("pinned-search-pages").await;
    let pin = snapshot.consult.evidence_head_sha.as_ref().unwrap();
    let mut request = lower_specimen(
        &repo,
        json!({"type":"search","address":{"lane":"lexical","query":"ledger","path_filter":"crates/ledger.rs"},"priority":"blocking"}),
    );
    let mut count = 0;
    loop {
        let drafts =
            crate::consult::pinned_follow_up::execute(&repo, pin, &request.kind, 7500, "").unwrap();
        assert!(drafts[0].unit_json.len() <= 22_500);
        let unit: Value = serde_json::from_str(&drafts[0].unit_json).unwrap();
        assert_eq!(unit["source"]["args"]["offset"], count);
        count += unit["hitCount"].as_u64().unwrap();
        assert_eq!(unit["source"]["args"]["omittedHits"], 947 - count);
        let next = unit["source"]["args"]["continuation"].clone();
        if next.is_null() {
            break;
        }
        request = lower_specimen(&repo, next);
    }
    assert_eq!(count, 947);
}

fn record_pinned_member_round(
    runtime: &ManagerRuntime,
    snapshot: &ConsultSnapshot,
    requests: Value,
) -> ConsultSnapshot {
    let id = &snapshot.consult.consult_id;
    if snapshot.consult.phase == LifecyclePhase::Classify {
        runtime.store.record_executable_plan(id,snapshot.consult.phase_epoch,&json!({"schema":1,"class":"AUDIT","evidence_mode":"shared","execution_mode":"vocabulary-restricted","gather":false,"panel_spec":{"size":1,"diversity":"family","class":"AUDIT"}}).to_string(),now_ms()).unwrap();
        let panel = PanelRoundInput {consult_id:id.clone(),round:0,
            panel_json:json!([{"routeKey":"mock/member","promptParams":{},"contextWindow":1000000,"maxOutputTokens":64000}]).to_string(),runner_up_json:"[]".into(),admission_snapshot_ref:"pinned-progress".into(),shortfall_json:None,selection_meta_json:None};
        assert!(matches!(
            runtime
                .store
                .enter_fanout(
                    ConsultPhase::Classify,
                    snapshot.consult.phase_epoch,
                    &panel,
                    now_ms()
                )
                .unwrap(),
            ConsultCasOutcome::Applied { .. }
        ));
    }
    let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
    let round = snapshot.consult.round;
    let watermark = runtime.store.list_consult_evidence(id, None).unwrap().len() as i64;
    let input = PrepareLlmAttemptInput {
        attempt_id: format!("{id}-member-r{round}"),
        consult_id: id.clone(),
        phase: ConsultPhase::Fanout,
        round,
        subject_key: "slot0:mock/member".into(),
        attempt_n: 1,
        input_evidence_watermark: watermark,
        send_payload_json: "{}".into(),
        payload_digest: payload_digest("{}").unwrap(),
        registry_context_json: Some(
            json!({"slot":0,"member":{"routeKey":"mock/member","promptParams":{}}}).to_string(),
        ),
        session_id: format!("{id}-session-r{round}"),
        send_id: format!("{id}-send-r{round}"),
        next_action_at: now_ms(),
    };
    runtime.store.prepare_llm_attempt(&input, now_ms()).unwrap();
    runtime
        .store
        .transition_llm_attempt(
            &input.attempt_id,
            prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
            now_ms(),
        )
        .unwrap();
    runtime.store.record_member_verdict(&input.attempt_id,&input.subject_key,&json!({"member_id":"mock/member","round":round,"based_on":format!("P{round}"),"basis_watermark":watermark,
        "verdict_status":if requests.as_array().unwrap().is_empty() {"final"} else {"need_more_context"},
        "claims":[{"id":"grounded","statement":"The adapter declaration is present; its mutation body remains unverified.","stance":"uncertain","target_claim_id":null,"confidence":0.5,"evidence_refs":[],"contra_evidence_refs":[]}],
        "residual_gaps":["ledger reset_lineage implementation body","native adapter ownership and cleanup body"],"narrative":"Preserve grounded findings, without claiming consensus.","requests":requests}).to_string(),"[]",now_ms()).unwrap();
    runtime.store.get_consult_snapshot(id).unwrap().unwrap()
}

async fn drive_pinned_round(
    runtime: &ManagerRuntime,
    snapshot: &ConsultSnapshot,
    requests: Value,
) -> ConsultSnapshot {
    let snapshot = record_pinned_member_round(runtime, snapshot, requests);
    let id = &snapshot.consult.consult_id;
    assert!(runtime.campaign.drive_consult_fanout(Arc::new(runtime.clone()).owned_campaign_ports(), &snapshot).await.unwrap());
    let mut snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
    let count = runtime
        .store
        .list_request_executions(id, snapshot.consult.round)
        .unwrap()
        .len();
    for _ in 0..=count {
        if snapshot.consult.phase != LifecyclePhase::Merge {
            break;
        }
        assert!(runtime.campaign.drive_consult_merge(Arc::new(runtime.clone()).owned_campaign_ports(), &snapshot).await.unwrap());
        snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
    }
    snapshot
}

#[tokio::test]
async fn permanently_unsatisfiable_followups_finalize_before_round_limit() {
    let (runtime, snapshot, _, _) = pinned_request_fixture("pinned-permanent-gap").await;
    let snapshot = drive_pinned_round(&runtime,&snapshot,json!([{"type":"callgraph","target":"crates/bridge/shim.rs:Journal","priority":"blocking","expected_discriminant":"native adapter ownership and cleanup body"},
        {"type":"follow_symbol","target":"reset_lineage","scope":"ledger transition implementation and replay behavior","priority":"blocking"}])).await;
    assert_eq!(snapshot.consult.phase, LifecyclePhase::Fanout);
    assert_eq!(snapshot.consult.round, 1);
    let snapshot = drive_pinned_round(&runtime,&snapshot,json!([{"type":"zoom","target":"crates/bridge/shim.rs:Journal","priority":"blocking","expected_discriminant":"Who owns Journal cleanup?"},
        {"type":"follow_symbol","target":"reset_lineage","scope":"missing ledger method body","priority":"blocking"}])).await;
    assert_eq!(snapshot.consult.phase, LifecyclePhase::Synthesize);
    assert_eq!(
        snapshot
            .attempts
            .iter()
            .filter(|attempt| attempt.phase == ConsultPhase::Fanout)
            .count(),
        2,
        "no redundant third member send"
    );
    let closed = runtime
        .campaign.follow_up_outcomes(runtime.campaign_ports(), &snapshot)
        .unwrap()
        .into_iter()
        .filter(|outcome| {
            outcome.status == crate::consult::follow_up_progress::OutcomeStatus::Closed
        })
        .collect::<Vec<_>>();
    assert_eq!(closed.len(), 1);
    let merge = runtime
        .store
        .get_merge_round(&snapshot.consult.consult_id, 1)
        .unwrap()
        .unwrap();
    assert!(
        merge.budget_json.contains("unresolvable_symbol")
            && merge.budget_json.contains("address {path,symbol}")
    );
    assert!(closed[0]
        .reason
        .as_ref()
        .unwrap()
        .contains("evidence_supply_gap: journal"));
    assert!(snapshot
        .member_verdicts
        .iter()
        .all(|verdict| verdict.verdict_json.contains("grounded")
            && verdict.verdict_json.contains("without claiming consensus")));
    assert!(runtime
        .store
        .list_request_executions(&snapshot.consult.consult_id, 1)
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn supported_fallback_and_different_symbol_path_are_not_closed() {
    let (runtime, snapshot, repo, _) = pinned_request_fixture("pinned-progress-identity").await;
    let snapshot = drive_pinned_round(&runtime,&snapshot,json!([{"type":"callgraph","target":"crates/bridge/shim.rs:Journal","priority":"blocking"}])).await;
    let mut requests = vec![
        lower_specimen(
            &repo,
            json!({"type":"follow_symbol","address":{"path":"crates/bridge/shim.rs","symbol":"Journal"},"priority":"blocking"}),
        ),
        lower_specimen(
            &repo,
            json!({"type":"callgraph","target":"crates/other.rs:Journal","priority":"blocking"}),
        ),
    ];
    for request in &mut requests {
        request.contributions[0].member_id = "slot0:mock/member".into();
    }
    let closed = crate::consult::follow_up_progress::close_repeated(
        &mut requests,
        &runtime.campaign.follow_up_outcomes(runtime.campaign_ports(), &snapshot).unwrap(),
        1,
    );
    assert!(closed.is_empty());
    assert_eq!(requests.len(), 2);
}

#[tokio::test]
async fn repeated_location_without_new_evidence_closes_with_body_continuation() {
    let (runtime, snapshot, _, _) = pinned_request_fixture("pinned-repeated-location").await;
    let request = json!([{"type":"search","address":{"lane":"lexical","query":"reset_lineage","path_filter":"crates/ledger.rs"},"priority":"blocking","expected_discriminant":"ledger mutation body"}]);
    let snapshot = drive_pinned_round(&runtime, &snapshot, request.clone()).await;
    let snapshot = drive_pinned_round(&runtime, &snapshot, request).await;
    assert_eq!(snapshot.consult.phase, LifecyclePhase::Synthesize);
    let outcomes = runtime.campaign.follow_up_outcomes(runtime.campaign_ports(), &snapshot).unwrap();
    let closed = outcomes
        .iter()
        .find(|outcome| outcome.reason_code.as_deref() == Some("no_new_evidence"))
        .unwrap();
    assert!(!closed.continuations.is_empty());
    assert!(closed.continuations[0].to_string().contains("start_line"));
}

#[tokio::test]
async fn repeated_unsupported_lane_closes_but_lexical_fallback_remains_actionable() {
    let (runtime, snapshot, repo, _) = pinned_request_fixture("pinned-repeated-lane").await;
    let snapshot = drive_pinned_round(&runtime, &snapshot, json!([{"type":"search","address":{"lane":"semantic","query":"raw_history","path_filter":"crates"},"priority":"blocking"}])).await;
    let mut fallback = vec![lower_specimen(
        &repo,
        json!({"type":"search","address":{"lane":"lexical","query":"raw_history","path_filter":"crates"},"priority":"blocking"}),
    )];
    assert!(crate::consult::follow_up_progress::close_repeated(
        &mut fallback,
        &runtime.campaign.follow_up_outcomes(runtime.campaign_ports(), &snapshot).unwrap(),
        1
    )
    .is_empty());
    let snapshot = drive_pinned_round(&runtime, &snapshot, json!([{"type":"search","address":{"lane":"semantic","query":" raw_history ","path_filter":"crates"},"priority":"blocking","expected_discriminant":"same need with new wording"}])).await;
    assert_eq!(snapshot.consult.phase, LifecyclePhase::Synthesize);
    let outcomes = runtime.campaign.follow_up_outcomes(runtime.campaign_ports(), &snapshot).unwrap();
    assert!(outcomes.iter().any(|outcome| outcome.reason_code.as_deref()
        == Some("repeated_permanent_need")
        && !outcome.alternatives.is_empty()));
}

#[tokio::test]
async fn transient_or_narrowed_request_progress_keeps_rounds_open() {
    let (runtime, mut snapshot, _, _) = pinned_request_fixture("pinned-progress-pattern").await;
    let baseline = runtime
        .store
        .list_consult_evidence(&snapshot.consult.consult_id, None)
        .unwrap()
        .len() as i64;
    let rounds = [
        json!([{"type":"callgraph","target":"crates/bridge/shim.rs:Journal","priority":"blocking"}]),
        json!([{"type":"read","target":"crates/bridge/shim.rs:339-472","priority":"blocking"},
            {"type":"read","target":"crates/ledger.rs:397-900","max_tokens":1,"priority":"blocking"}]),
        json!([{"type":"search","address":{"lane":"lexical","query":"raw_history","path_filter":"crates"},"priority":"blocking"}]),
        json!([{"type":"read","target":"crates/opencode.rs:1005-1065","priority":"blocking"},
            {"type":"search","address":{"lane":"lexical","query":"reset_lineage","path_filter":"crates/ledger.rs"},"priority":"blocking"}]),
    ];
    let mut watermarks = vec![55];
    for (round, requests) in rounds.into_iter().enumerate() {
        snapshot = drive_pinned_round(&runtime, &snapshot, requests).await;
        assert_eq!(
            snapshot.consult.phase,
            LifecyclePhase::Fanout,
            "progress in round {round} must preserve later requests"
        );
        assert_eq!(snapshot.consult.round, round as i64 + 1);
        watermarks.push(
            55 + runtime
                .store
                .list_consult_evidence(&snapshot.consult.consult_id, None)
                .unwrap()
                .len() as i64
                - baseline,
        );
    }
    assert_eq!(watermarks, vec![55, 55, 56, 57, 59]);
    let outcomes = runtime.campaign.follow_up_outcomes(runtime.campaign_ports(), &snapshot).unwrap();
    assert!(outcomes.iter().any(|outcome| outcome.status
        == crate::consult::follow_up_progress::OutcomeStatus::Refused
        && !outcome.permanent));
    assert!(
        outcomes
            .iter()
            .filter(|outcome| !outcome.unit_ids.is_empty())
            .count()
            >= 4
    );
    let root = PathBuf::from(snapshot.consult.repository_root());
    let blocking = lower_specimen(
        &root,
        json!({"type":"search","address":{"lane":"lexical","query":"restore","path_filter":"crates"},"priority":"blocking"}),
    );
    let mut curiosity = lower_specimen(
        &root,
        json!({"type":"read","address":{"path":"crates/ledger.rs","start_line":1,"end_line":950},"priority":"curiosity"}),
    );
    curiosity.contributions[0].ordinal = 1;
    let carry = prefrontal_core::consult::RequestCarry {
        request: blocking.clone(),
        carry_count: 1,
    };
    let deferred =
        prefrontal_core::consult::requests::arbitrate_requests_at(&[], &[carry.clone()], 0, true);
    assert_eq!(
        deferred.carries[0].request.contributions[0].priority,
        RequestPriority::Blocking
    );
    let arbitration =
        prefrontal_core::consult::requests::arbitrate_requests_at(&[curiosity], &[carry], 1, true);
    assert_eq!(
        arbitration.granted[0].key, blocking.key,
        "carried blocking evidence must outrank a broad curiosity read"
    );
}

#[tokio::test]
async fn final_round_preserves_unfulfilled_discriminants() {
    use crate::consult::follow_up_progress::OutcomeStatus;

    let (runtime, snapshot, _, _) = pinned_request_fixture("pinned-final-gaps").await;
    let fulfilled = "raw_history implementation body";
    let search = json!({"type":"search","address":{"lane":"lexical","query":"raw_history","path_filter":"crates/bridge/shim.rs"},"priority":"blocking","expected_discriminant":fulfilled});
    let snapshot = drive_pinned_round(&runtime,&snapshot,json!([
        {"type":"search","address":{"lane":"lexical","query":"reset_lineage","path_filter":"crates/ledger.rs"},"priority":"blocking","expected_discriminant":"ledger reset_lineage implementation body"},
        {"type":"callgraph","target":"crates/bridge/shim.rs:Journal","priority":"blocking","expected_discriminant":"native adapter ownership and cleanup body"},
        search.clone()
    ])).await;
    let outcomes = runtime.campaign.follow_up_outcomes(runtime.campaign_ports(), &snapshot).unwrap();
    let pending = outcomes.iter().find(|outcome| {
        outcome.request.contributions.iter().any(|item| item.expected_discriminant.as_deref() == Some(fulfilled))
    }).unwrap();
    assert_eq!(pending.status, OutcomeStatus::Partial);
    assert_eq!(pending.continuations.len(), 1);
    assert_eq!(pending.continuations[0]["address"], json!({"path":"crates/bridge/shim.rs","start_line":339,"end_line":399}));

    let snapshot = drive_pinned_round(&runtime, &snapshot, json!([
        pending.continuations[0],
        search,
        {"type":"read","target":"crates/ledger.rs:810-812","priority":"blocking"}
    ])).await;
    let outcomes = runtime.campaign.follow_up_outcomes(runtime.campaign_ports(), &snapshot).unwrap();
    let resolved = outcomes.iter().filter(|outcome| outcome.request.key == pending.request.key).collect::<Vec<_>>();
    assert_eq!(resolved.len(), 2);
    assert_eq!(resolved[0].status, OutcomeStatus::Executed);
    assert_eq!(resolved[1].status, OutcomeStatus::Closed);
    assert!(resolved.iter().all(|outcome| outcome.continuations.is_empty() && outcome.alternatives.is_empty()));

    let snapshot = drive_pinned_round(&runtime, &snapshot, json!([])).await;
    assert_eq!(snapshot.consult.phase, LifecyclePhase::Synthesize);
    runtime.campaign.drive_consult_synthesize(runtime.owned_campaign_ports(), &snapshot).await.unwrap();
    let snapshot = runtime
        .store
        .get_consult_snapshot(&snapshot.consult.consult_id)
        .unwrap()
        .unwrap();
    let context: Value =
        serde_json::from_str(&snapshot.synthesis_result.as_ref().unwrap().result_json).unwrap();
    let gaps = &context["header"]["evidenceSupplyGaps"];
    assert!(!gaps.to_string().contains(fulfilled), "{gaps}");
    assert!(gaps
        .to_string()
        .contains("ledger reset_lineage implementation body"));
    assert!(gaps
        .to_string()
        .contains("native adapter ownership and cleanup body"));
    assert!(
        gaps.to_string().contains("bodyContinuation") || gaps.to_string().contains("start_line")
    );
    assert!(context.to_string().contains("grounded"));
}

/// Every request a panel seat is shown as something to submit (the role's request
/// examples, the pinned backend's forms, refusal alternatives, and page and body
/// continuations) passes the panel member's submit schema unchanged. Seats on routes
/// that cannot constrain their output to the schema copy these verbatim. Broca still
/// validates the submission afterwards, and core refuses the whole verdict when a
/// request lacks a required key.
#[tokio::test]
async fn every_request_a_seat_is_shown_passes_the_submit_schema() {
    let schema = crate::consult::reply_contracts::ATHENA_PANEL_MEMBER_CONTRACT.schema();
    let validator = jsonschema::validator_for(&schema).unwrap();
    let assert_submittable = |source: &str, request: &Value| {
        let verdict = json!({"member_id": "m0", "round": 0, "verdict_status": "need_more_context",
            "based_on": "P0", "basis_watermark": 0, "claims": [], "residual_gaps": [],
            "narrative": "n", "requests": [request]});
        let errors: Vec<String> = validator
            .iter_errors(&verdict)
            .map(|error| error.to_string())
            .collect();
        assert!(errors.is_empty(), "{source}: {request} fails the submit schema: {errors:?}");
    };
    let mut shown = 0;

    let (runtime, snapshot, repo, _) = pinned_request_fixture("pinned-submittable").await;
    let payload: Value = serde_json::from_str(&prepare_pinned_panel_payload(&runtime, &snapshot)).unwrap();
    let persona = payload["system"].as_str().expect("panel seat system prompt");
    for span in persona.split('`').filter(|span| span.starts_with("{\"type\"")) {
        let request: Value = serde_json::from_str(span)
            .unwrap_or_else(|error| panic!("role example {span} does not parse: {error}"));
        assert_submittable("role example", &request);
        shown += 1;
    }
    assert!(shown >= 5, "the panel seat system prompt lost its request examples");

    for form in crate::consult::pinned_follow_up::capabilities(22_500)["forms"]
        .as_array()
        .unwrap()
    {
        assert_submittable("pinned backend form", form);
    }

    for kind in [
        ResolvedRequestKind::Callgraph { op: "callers".into(), symbol: "a#reset_lineage".into(), depth: 1 },
        ResolvedRequestKind::Symbol { operation: EvidenceRequestType::Zoom, symbol: "Journal".into(), path: "crates/bridge/shim.rs".into() },
        ResolvedRequestKind::Search { lane: "semantic".into(), query: "raw_history".into(), path_filter: None, offset: 0 },
        ResolvedRequestKind::Read { path: "crates/ledger.rs".into(), start_line: 1, end_line: 2 },
    ] {
        let refusal = crate::consult::follow_up_progress::refusal_detail(&kind, "unsupported_pinned_kind");
        assert_submittable("refusal alternative", &refusal["alternative"]);
    }

    let pin = snapshot.consult.evidence_head_sha.as_ref().unwrap();
    let mut continuations = 0;
    for kind in [
        ResolvedRequestKind::Read { path: "crates/ledger.rs".into(), start_line: 397, end_line: 900 },
        ResolvedRequestKind::Search { lane: "lexical".into(), query: "ledger".into(), path_filter: Some("crates/ledger.rs".into()), offset: 0 },
    ] {
        let drafts = crate::consult::pinned_follow_up::execute(&repo, pin, &kind, 7500, "").unwrap();
        let unit: Value = serde_json::from_str(&drafts[0].unit_json).unwrap();
        for field in ["continuation", "bodyContinuation"] {
            let next = &unit["source"]["args"][field];
            if !next.is_null() {
                assert_submittable(field, next);
                continuations += 1;
            }
        }
    }
    // A paged read yields a continuation; a paged search yields one plus a body read.
    assert_eq!(continuations, 3);
}

async fn pinned_diff_fixture(label: &str, spacing: usize) -> (Arc<ManagerRuntime>, ConsultSnapshot, PathBuf, String, String) {
    let (runtime, snapshot, repo, _) = pinned_request_fixture(label).await;
    let original = (0..180).map(|n| format!("// row {n}: {}\n", "雪 \\\"content\\\" ".repeat(12))).collect::<Vec<_>>();
    std::fs::write(repo.join("crates/diff.rs"), original.concat()).unwrap();
    evidence_git(&repo, &["add", "crates/diff.rs"]);
    evidence_git(&repo, &["commit", "-qm", "diff base"]);
    let base = evidence_git(&repo, &["rev-parse", "HEAD"]);
    let changed = original.iter().enumerate().map(|(n, line)| if n % spacing == 0 { format!("{line}// changed row {n}\n") } else { line.clone() }).collect::<String>();
    std::fs::write(repo.join("crates/diff.rs"), changed).unwrap();
    evidence_git(&repo, &["add", "crates/diff.rs"]);
    evidence_git(&repo, &["commit", "-qm", "diff tip"]);
    let pin = evidence_git(&repo, &["rev-parse", "HEAD"]);
    (runtime, snapshot, repo, pin.clone(), format!("{base}..{pin}"))
}

#[tokio::test]
async fn pinned_seat_diff_resolves_head_and_its_parents_at_evidence_ref() {
    let (_runtime, _snapshot, repo, pin, range) = pinned_diff_fixture("pinned-seat-head-alias", 20).await;
    let (base, _) = range.split_once("..").unwrap();
    let path = "crates/diff.rs";
    let text = std::fs::read_to_string(repo.join(path)).unwrap();
    std::fs::write(repo.join(path), format!("{text}// only at checkout HEAD\n")).unwrap();
    evidence_git(&repo, &["commit", "-qam", "change after the pin"]);

    for (alias, named) in [("HEAD~1..HEAD", "HEAD~1..HEAD"), ("HEAD^..HEAD", ""), ("@~1..@", "")] {
        let request = lower_specimen(&repo, json!({"type":"git","address":{"fact":"diff","git_ref":alias,"path":path},"priority":"blocking"}));
        let draft = crate::consult::pinned_follow_up::execute(&repo, &pin, &request.kind, 10_000, named).unwrap().remove(0);
        let unit: Value = serde_json::from_str(&draft.unit_json).unwrap();
        assert_eq!(unit["source"]["args"]["base"], base, "{alias}");
        assert_eq!(unit["source"]["args"]["tip"], pin, "{alias}");
        let patch = unit["text"].as_str().unwrap();
        assert!(patch.contains("+// changed row 0"), "{patch}");
        assert!(!patch.contains("only at checkout HEAD"), "{patch}");
    }
}

#[tokio::test]
async fn pinned_large_diff_pages_by_whole_hunks_and_continues_exactly() {
    let (_runtime, _snapshot, repo, pin, range) = pinned_diff_fixture("pinned-diff-pages", 20).await;
    let diff = evidence_git(&repo, &["diff", &range, "--", "crates/diff.rs"]);
    let expected_hunks = diff.lines().filter(|line| line.starts_with("@@ ")).count();
    assert_eq!(expected_hunks, 9);
    let mut request = lower_specimen(&repo, json!({"type":"git","address":{"fact":"diff","git_ref":range,"path":"crates/diff.rs"},"priority":"blocking"}));
    let validator = jsonschema::validator_for(&crate::consult::reply_contracts::ATHENA_PANEL_MEMBER_CONTRACT.schema()).unwrap();
    let mut body = String::new();
    let mut next_hunk = 1;
    let mut page_count = 0;
    let mut evidence = Vec::new();
    loop {
        let drafts = crate::consult::pinned_follow_up::execute(&repo, &pin, &request.kind, 2500, "").unwrap();
        assert!(drafts[0].unit_json.len() <= 7500);
        let unit: Value = serde_json::from_str(&drafts[0].unit_json).unwrap();
        evidence.push(prefrontal_core::consult::EvidenceRecord {
            consult_id: "diff-pages".into(), unit_id: format!("page-{page_count}"), unit_seq: page_count as i64,
            kind: drafts[0].kind.clone(), unit_json: drafts[0].unit_json.clone(), superseded_by: None,
            producer_key: "diff-pages".into(), source_fingerprint: drafts[0].source_fingerprint.clone(), created_at: 0,
        });
        assert_eq!(unit["source"]["args"]["totalHunks"], expected_hunks);
        assert_eq!(unit["source"]["args"]["hunks"]["from"], next_hunk);
        assert_eq!(unit["source"]["args"]["hunks"]["offset"], 0);
        assert_eq!(unit["lineRange"]["startLine"], next_hunk);
        let text = unit["text"].as_str().unwrap();
        assert!(text.starts_with("diff --git a/crates/diff.rs b/crates/diff.rs\n"));
        body.push_str(&text[text.find("@@ ").unwrap()..]);
        let last = unit["lineRange"]["endLine"].as_u64().unwrap();
        assert_eq!(text.lines().filter(|line| line.starts_with("@@ ")).count() as u64, last - next_hunk + 1);
        let next = unit["source"]["args"]["continuation"].clone();
        page_count += 1;
        if next.is_null() {
            assert_eq!(last as usize, expected_hunks);
            break;
        }
        assert!(unit["source"]["args"]["pageNote"].as_str().unwrap().starts_with("Diff page with hunks "));
        assert!(validator.is_valid(&json!({"member_id":"m0","round":0,"verdict_status":"need_more_context","based_on":"P0","basis_watermark":0,"claims":[],"residual_gaps":[],"narrative":"n","requests":[next.clone()]})));
        next_hunk = last + 1;
        assert_eq!(next["address"]["hunks"]["from"], next_hunk);
        let next_request = lower_specimen(&repo, next);
        assert_ne!(next_request.key, request.key);
        request = next_request;
        assert!(page_count < expected_hunks);
    }
    assert!(page_count > 1);
    assert_eq!(body.trim_end(), &diff[diff.find("@@ ").unwrap()..]);
    let execution = prefrontal_core::consult::RequestExecutionRecord {
        round: 0, request_key: request.key.clone(), kind: prefrontal_core::consult::RequestKind::Deterministic,
        state: prefrontal_core::consult::RequestState::Executed, input_evidence_watermark: 0,
        unit_ids_json: Some(serde_json::to_string(&evidence.iter().map(|unit| &unit.unit_id).collect::<Vec<_>>()).unwrap()), error_json: None,
    };
    let outcome = crate::consult::follow_up_progress::outcome(0, &request, &execution, &evidence);
    assert_eq!(outcome.status, crate::consult::follow_up_progress::OutcomeStatus::Executed);
    assert!(outcome.continuations.is_empty(), "consumed git pages must not leave stale evidence gaps");

    let subset = lower_specimen(&repo, json!({"type":"git","address":{"fact":"diff","git_ref":range,"path":"crates/diff.rs","hunks":{"from":2,"to":3}},"priority":"blocking"}));
    let draft = crate::consult::pinned_follow_up::execute(&repo, &pin, &subset.kind, 10_000, "").unwrap().remove(0);
    let unit: Value = serde_json::from_str(&draft.unit_json).unwrap();
    assert_eq!(unit["lineRange"], json!({"startLine":2,"endLine":3}));
    assert!(unit["source"]["args"]["continuation"].is_null());
    assert_eq!(unit["text"].as_str().unwrap().lines().filter(|line| line.starts_with("@@ ")).count(), 2);
}

#[tokio::test]
async fn pinned_diff_continuation_keeps_original_endpoints() {
    let (_runtime, _snapshot, repo, original_tip, original_range) =
        pinned_diff_fixture("pinned-diff-moving-endpoint", 20).await;
    let (base, _) = original_range.split_once("..").unwrap();
    evidence_git(&repo, &["branch", "review-base", base]);
    evidence_git(&repo, &["branch", "review-tip", &original_tip]);
    let path = repo.join("crates/diff.rs");
    let later_text = std::fs::read_to_string(&path).unwrap() + "// later edit\n";
    std::fs::write(&path, later_text).unwrap();
    evidence_git(&repo, &["add", "crates/diff.rs"]);
    evidence_git(&repo, &["commit", "-qm", "later edit"]);
    let pin = evidence_git(&repo, &["rev-parse", "HEAD"]);
    let request = lower_specimen(
        &repo,
        json!({"type":"git","address":{"fact":"diff","git_ref":"review-base..review-tip","path":"crates/diff.rs"},"priority":"blocking"}),
    );
    let page = |request: &ResolvedRequest| -> Value {
        let drafts =
            crate::consult::pinned_follow_up::execute(&repo, &pin, &request.kind, 2500, "")
                .unwrap();
        serde_json::from_str(&drafts[0].unit_json).unwrap()
    };

    let first = page(&request);
    assert_eq!(first["source"]["args"]["base"], base);
    assert_eq!(first["source"]["args"]["tip"], original_tip);
    let continuation = first["source"]["args"]["continuation"].clone();
    assert_eq!(continuation["address"]["git_ref"], original_range);
    evidence_git(&repo, &["branch", "-f", "review-base", &original_tip]);
    evidence_git(&repo, &["branch", "-f", "review-tip", &pin]);

    let next = page(&lower_specimen(&repo, continuation));
    assert_eq!(next["source"]["args"]["base"], base);
    assert_eq!(next["source"]["args"]["tip"], original_tip);
}

#[tokio::test]
async fn pinned_named_symbolic_diff_outside_pin_can_continue() {
    let (runtime, mut snapshot, repo, tip, resolved_range) =
        pinned_diff_fixture("pinned-named-diff-pages", 20).await;
    let (base, _) = resolved_range.split_once("..").unwrap();
    evidence_git(&repo, &["branch", "named-base", base]);
    evidence_git(&repo, &["branch", "named-tip", &tip]);
    snapshot.consult.prompt_json = json!({"prompt":"Review range named-base..named-tip"}).to_string();
    let request = lower_specimen(
        &repo,
        json!({"type":"git","address":{"fact":"diff","git_ref":"named-base..named-tip","path":"crates/diff.rs"},"priority":"blocking","max_tokens":2500}),
    );
    let root = runtime.campaign.evidence_read_root(runtime.campaign_ports(), &snapshot.consult).await.unwrap();
    let client = IncludeOriginAft { root: repo.clone(), symbol_path: repo.join("crates/diff.rs"), calls: Default::default() };
    let drafts = runtime.campaign.execute_deterministic_request_with_client(runtime.campaign_ports(), &snapshot, &request, &root, &client).await.unwrap();
    assert!(drafts.len() > 1, "the runtime must consume the authorized continuation");
    for draft in drafts.iter().skip(1) {
        let page: Value = serde_json::from_str(&draft.unit_json).unwrap();
        assert_eq!(page["source"]["args"]["range"], resolved_range);
    }
}

#[tokio::test]
async fn pinned_oversized_diff_hunk_splits_at_exact_line_offsets() {
    let (_runtime, _snapshot, repo, pin, range) = pinned_diff_fixture("pinned-diff-single-hunk", 1).await;
    let diff = evidence_git(&repo, &["diff", &range, "--", "crates/diff.rs"]);
    assert_eq!(diff.lines().filter(|line| line.starts_with("@@ ")).count(), 1);
    let mut request = lower_specimen(&repo, json!({"type":"git","address":{"fact":"diff","git_ref":range,"path":"crates/diff.rs","hunks":{"from":1,"to":1}},"priority":"blocking"}));
    let mut body = String::new();
    let mut offset = 0;
    let mut pages = 0;
    loop {
        let draft = crate::consult::pinned_follow_up::execute(&repo, &pin, &request.kind, 2500, "").unwrap().remove(0);
        assert!(draft.unit_json.len() <= 7500);
        let unit: Value = serde_json::from_str(&draft.unit_json).unwrap();
        assert_eq!(unit["lineRange"], json!({"startLine":1,"endLine":1}));
        assert_eq!(unit["source"]["args"]["hunks"]["offset"], offset);
        let text = unit["text"].as_str().unwrap();
        let hunk_start = text.find("@@ ").unwrap();
        let body_start = if offset == 0 { hunk_start } else { hunk_start + text[hunk_start..].find('\n').unwrap() + 1 };
        body.push_str(&text[body_start..]);
        let next = unit["source"]["args"]["continuation"].clone();
        pages += 1;
        if next.is_null() { break; }
        assert_eq!(next["address"]["hunks"]["from"], 1);
        let end_offset = unit["source"]["args"]["hunks"]["endOffset"].as_u64().unwrap();
        assert!(end_offset > offset);
        assert_eq!(next["address"]["hunks"]["offset"], end_offset);
        offset = end_offset;
        request = lower_specimen(&repo, next);
        assert!(pages < 100);
    }
    assert!(pages > 1);
    assert_eq!(body.trim_end(), &diff[diff.find("@@ ").unwrap()..]);
}

#[tokio::test]
async fn pinned_overlong_read_and_search_lines_truncate_without_losing_continuation() {
    let (_runtime, _snapshot, repo, _, _) = pinned_diff_fixture("pinned-long-lines", 20).await;
    let long_line = format!("needle {}", "雪\\\"".repeat(12_000));
    std::fs::write(repo.join("crates/long.rs"), format!("{long_line}\nneedle tail\n")).unwrap();
    evidence_git(&repo, &["add", "crates/long.rs"]);
    evidence_git(&repo, &["commit", "-qm", "long line"]);
    let pin = evidence_git(&repo, &["rev-parse", "HEAD"]);
    let request = lower_specimen(&repo, json!({"type":"read","address":{"path":"crates/long.rs","start_line":1,"end_line":2},"priority":"blocking"}));
    let draft = crate::consult::pinned_follow_up::execute(&repo, &pin, &request.kind, 2500, "").unwrap().remove(0);
    assert!(draft.unit_json.len() <= 7500);
    let unit: Value = serde_json::from_str(&draft.unit_json).unwrap();
    assert!(unit["text"].as_str().unwrap().contains(&format!("[line truncated; the full line is {} bytes]", long_line.len())));
    assert_eq!(unit["truncated"], true);
    assert_eq!(unit["endLine"], 1);
    let next = lower_specimen(&repo, unit["source"]["args"]["continuation"].clone());
    let next = crate::consult::pinned_follow_up::execute(&repo, &pin, &next.kind, 2500, "").unwrap().remove(0);
    let next: Value = serde_json::from_str(&next.unit_json).unwrap();
    assert_eq!(next["text"], "2: needle tail\n");
    let search = lower_specimen(&repo, json!({"type":"search","address":{"lane":"lexical","query":"needle","path_filter":"crates/long.rs","offset":0},"priority":"blocking"}));
    let draft = crate::consult::pinned_follow_up::execute(&repo, &pin, &search.kind, 2500, "").unwrap().remove(0);
    assert!(draft.unit_json.len() <= 7500);
    let unit: Value = serde_json::from_str(&draft.unit_json).unwrap();
    assert!(unit["laneStatus"].as_str().unwrap().contains("[line truncated; the full line is "));
    assert_eq!(unit["source"]["args"]["continuation"]["address"]["offset"], 1);

    let diff = lower_specimen(&repo, json!({"type":"git","address":{"fact":"diff","git_ref":format!("HEAD~1..{pin}"),"path":"crates/long.rs"},"priority":"blocking"}));
    let first = crate::consult::pinned_follow_up::execute(&repo, &pin, &diff.kind, 2500, "").unwrap().remove(0);
    let first: Value = serde_json::from_str(&first.unit_json).unwrap();
    let next = lower_specimen(&repo, first["source"]["args"]["continuation"].clone());
    let next = crate::consult::pinned_follow_up::execute(&repo, &pin, &next.kind, 2500, "").unwrap().remove(0);
    assert!(next.unit_json.len() <= 7500);
    let next: Value = serde_json::from_str(&next.unit_json).unwrap();
    assert!(next["text"].as_str().unwrap().contains(&format!("[line truncated; the full line is {} bytes]", long_line.len() + 1)));
    assert_eq!(next["source"]["args"]["hunks"]["offset"], 1);
    assert_eq!(next["source"]["args"]["continuation"]["address"]["hunks"]["offset"], 2);
}

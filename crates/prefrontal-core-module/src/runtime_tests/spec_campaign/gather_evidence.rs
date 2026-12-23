//! Gather/evidence domain-local structural tests.

use crate::catalog_follower::read_daemon_catalog_modules_once;
use crate::clock::now_ms;
use crate::gather_evidence::final_output::{
    parse_gather_final_output, GatherFinalOutput, GatherFinalSnippet,
};
use crate::gather_evidence::snippet::{
    cargo_workspace_member_dirs, read_snippet_from_root, read_snippet_from_root_with_metadata,
    snippet_token_ceiling, SnippetLines, TRUNCATION_MARKER_PREFIX,
};
use crate::gather_evidence::validation::{
    validate_evidence_draft_with_context, EvidenceRuntimeError, RECORD_EVIDENCE_TEXT_FIELD_LIMIT,
};
use crate::gather_evidence::{ConsultGatherRegistryContext, GatherEvidence};
use crate::manager_runtime::tests::{
    runtime, runtime_with_cooldown_recorder, runtime_with_seated_panel,
    spawn_fake_aft_catalog_daemon,
};
use crate::manager_runtime::{observe_run_row, ManagerRuntime};
use crate::runtime_tests::consult_worktree::consult::{
    create_runtime_consult, FakeRouteCooldownRecorder, MID_ROSTER,
};
use crate::runtime_tests::spec_campaign::campaign_scaffolding::{allowed_source_tools, draft};
use prefrontal_campaign::campaign::scaffolding::sha256_bytes;
use prefrontal_campaign::consult::runtime::consult_attempt_id;
use prefrontal_campaign::gather_evidence::runtime::{
    canonical_gather_caller_directory, consult_gather_registry_context, evidence_drift_context,
    git_dirty_for_directory, git_fact_draft, git_head_for_directory,
    ingest_gather_final_output_with, merge_overlapping_snippets, prepare_consult_evidence_drafts,
    short_evidence_sha,
};
use prefrontal_campaign::gather_evidence::service_items::ObserveRunGuard;
use prefrontal_campaign::spec::runtime::{phase_attempts, render_spec_evidence_snapshot};
use prefrontal_core::campaign::types::SpecRoundRecord;
use prefrontal_core::consult::store::ConsultStore;
use prefrontal_core::consult::types::{
    ConsultCasOutcome, ConsultPhase, MergeRoundInput, PanelRoundInput, RequestExecutionInput,
    RequestKind, ResolvedRequest, ResolvedRequestKind,
};
use prefrontal_core::evidence::types::{
    EvidencePayload, EvidenceSource, EvidenceUnit, EvidenceUnitDraft, LineRange, OmissionWhy,
    SnippetEvidence,
};
use prefrontal_core::manager::canonical::{CanonicalMessage, CanonicalPart};
use prefrontal_process::Command;
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

#[test]
fn command_and_query_paths_copy_gather_state_without_exposing_the_registry() {
    let component = GatherEvidence::default();
    component
        .open_for_session(
            "gather-session",
            "gather-id",
            Some("head".to_string()),
            None,
            None,
        )
        .expect("open gather");

    assert_eq!(
        component.gather_id("gather-session"),
        Some("gather-id".to_string())
    );
    assert!(component
        .units("gather-session")
        .expect("copy active units")
        .is_empty());
    assert_eq!(component.canary_rejections("gather-session"), Some(0));
    assert!(component.close_for_session("gather-session").is_some());
}

macro_rules! gather_evidence_manager_tests_items {
    () => {

    #[tokio::test]
    async fn gather_restart_reuses_the_durable_class_capacity_estimate() {
        let (runtime, routing) = runtime_with_seated_panel(&MID_ROSTER);
        init_git_repo(&runtime.core_ctx.project_root);
        let id = "ct-gather-capacity-restart";
        create_runtime_consult(&runtime, id, &[]);
        let mut envelope: Value = serde_json::from_str(&crate::runtime_tests::spec_campaign::campaign_scaffolding::runtime_behavior_tests::executable_panel_envelope("EXPLAIN", 1)).unwrap();
        envelope["requestedPlan"]["gather"] = json!(true);
        envelope["executedPlan"]["gather"] = json!(true);
        let conn = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
        conn.execute("UPDATE consult SET phase='gather',classified_plan_json=?2 WHERE consult_id=?1",
            rusqlite::params![id, envelope.to_string()]).unwrap();
        conn.execute("INSERT INTO classify_attempt (consult_id,plan_json,failure_json,applied_default,attempt_id,created_at) VALUES (?1,?2,NULL,0,?3,?4)",
            rusqlite::params![id, envelope["executedPlan"].to_string(), format!("classify-{id}"), now_ms()]).unwrap();
        drop(conn);
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        let expected = runtime.campaign.consult_package_ceiling(runtime.campaign_ports(), &snapshot).await.unwrap().unwrap();
        assert_eq!(routing.panel_select_calls.lock().unwrap().len(), 1);
        assert!(runtime.store.list_panel_rounds(id).unwrap().is_empty(), "a probe is not a frozen panel");

        let (db, root) = (runtime.core_ctx.sqlite_path.clone(), runtime.core_ctx.project_root.clone());
        let reopen = prefrontal_test_support::prepare_store_restart(runtime.store.as_ref(), "alfonso-mgr-cooldown-test", &db);
        drop(runtime);
        let store = Arc::new(reopen());
        let restarted_routing = Arc::new(FakeRouteCooldownRecorder::default());
        *restarted_routing.select_result.lock().unwrap() = Some(Ok(crate::routing_cooldown::RouteSelectResult {
            decision_surface: crate::routing_cooldown::DecisionSurface::Legacy,
            selected: crate::routing_cooldown::SelectedRoute { model: Value::Null,
                route_key: "mock/gather".into(), capacity_key: "mock".into(), prompt_params: json!({}) },
            decision_id: "gather-after-restart".into(),
        }));
        let restarted = Arc::new(ManagerRuntime::new_with_cooldown_for_tests(store,
            root.join("conn.json"), db, root, restarted_routing.clone()));
        spawn_fake_aft_catalog_daemon(&restarted).await;
        let resumed = restarted.store.get_consult_snapshot(id).unwrap().unwrap();
        assert!(!restarted.campaign.drive_consult_gather(restarted.owned_campaign_ports(), &resumed).await.unwrap());
        assert_eq!(restarted.campaign.consult_package_ceiling(restarted.campaign_ports(), &resumed).await.unwrap(), Some(expected.clone()));
        assert!(restarted_routing.panel_select_calls.lock().unwrap().is_empty(), "both gather ceiling reads must reuse durable capacity");
        let snapshot = restarted.store.get_consult_snapshot(id).unwrap().unwrap();
        let attempt = phase_attempts(&snapshot, ConsultPhase::Gather).last().copied().unwrap();
        let context: Value = serde_json::from_str(attempt.registry_context_json.as_deref().unwrap()).unwrap();
        assert_eq!(context["maxPackageTokens"], expected.tokens);
    }

    #[tokio::test]
    async fn merge_gather_preparation_rebases_search_prompt_without_changing_request_identity() {
        assert_merge_gather_preparation(Some(32_000)).await;
    }

    #[tokio::test]
    async fn merge_gather_preparation_without_ceiling_keeps_drift_context() {
        assert_merge_gather_preparation(None).await;
    }

    async fn assert_merge_gather_preparation(context_window: Option<u64>) {
        use prefrontal_campaign::gather_evidence::runtime::{estimate_tokens, render_consult_evidence_package};

        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        *recorder.select_result.lock().unwrap() = Some(Ok(crate::routing_cooldown::RouteSelectResult {
            decision_surface: crate::routing_cooldown::DecisionSurface::Legacy,
            selected: crate::routing_cooldown::SelectedRoute {
                model: json!({}),
                route_key: "mock/gather".into(),
                capacity_key: String::new(),
                prompt_params: json!({}),
            },
            decision_id: "frozen-merge-search".into(),
        }));
        let runtime = runtime_with_cooldown_recorder(recorder);
        let project_root = &runtime.core_ctx.project_root;
        init_git_repo(project_root);
        let git = |args: &[&str]| {
            let status = Command::git().current_dir(project_root).args(args).status().unwrap();
            assert!(status.success(), "git {args:?}");
        };
        std::fs::write(project_root.join("retired.md"), "previous evidence\n").unwrap();
        git(&["add", "retired.md"]);
        git(&["commit", "-qm", "add predecessor citation"]);
        let pinned = git_head_for_directory(project_root).unwrap();
        spawn_fake_aft_catalog_daemon(&runtime).await;
        let consult = create_runtime_consult(&runtime, "ct-frozen-merge-search", &[]);
        runtime.store.pin_evidence_head_sha(&consult.consult_id, &pinned, now_ms()).unwrap();
        let conn = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
        conn.execute("UPDATE consult SET evidence_ref='refs/heads/evidence-live' WHERE consult_id=?1", [&consult.consult_id]).unwrap();
        git(&["update-ref", "refs/heads/evidence-live", &pinned]);
        let consult = runtime.store.get_consult(&consult.consult_id).unwrap().unwrap();
        let worktrees = prefrontal_test_support::ScratchDir::new("frozen-merge-evidence");
        {
            let mut config = runtime.core_ctx.worktrees.lock().unwrap();
            config.root = Some(worktrees.path().to_string_lossy().into_owned());
            config.hydrate_enabled = false;
        }
        let evidence_root = runtime.campaign.evidence_read_root(runtime.campaign_ports(), &consult).await.unwrap();
        assert_ne!(evidence_root, runtime.core_ctx.project_root);

        let unit = |id: &str, path: &str, text: &str, supersedes: Vec<String>| EvidenceUnit {
            id: id.into(),
            payload: EvidencePayload::Snippet(SnippetEvidence {
                path: path.into(), lang: "markdown".into(), start_line: 1, end_line: 1,
                content_sha256: sha256_bytes(text.as_bytes()), text: text.into(), file_total_lines: 1,
                complete: Some(true), truncated: false, omitted_line_ranges: Vec::new(), source_sha256: None,
            }),
            source: EvidenceSource { tool: "read".into(), args: json!({"filePath":path}) },
            gathered_at_git_head: pinned.clone(),
            supersedes,
        };
        let evidence = [
            unit("ev-1", "retired.md", "previous evidence", vec![]),
            unit("ev-2", "README.md", "test", vec!["ev-1".into()]),
        ];
        for (i, unit) in evidence.iter().enumerate() {
            conn.execute(
                "INSERT INTO consult_evidence (consult_id,unit_id,unit_seq,kind,unit_json,producer_key,source_fingerprint,created_at)
                 VALUES (?1,?2,?3,?4,?5,'fixture',?2,?6)",
                rusqlite::params![consult.consult_id, unit.id, i as i64 + 1, unit.kind(), serde_json::to_string(unit).unwrap(), now_ms()],
            ).unwrap();
        }
        conn.execute("UPDATE consult_evidence SET superseded_by='ev-2' WHERE consult_id=?1 AND unit_id='ev-1'", [&consult.consult_id]).unwrap();
        std::fs::write(project_root.join("README.md"), "changed active citation\n").unwrap();
        std::fs::write(project_root.join("retired.md"), "changed superseded citation\n").unwrap();
        git(&["add", "README.md", "retired.md"]);
        git(&["commit", "-qm", "move evidence ref"]);
        let moved = git_head_for_directory(project_root).unwrap();
        git(&["update-ref", "refs/heads/evidence-live", &moved]);

        let live_path = runtime.core_ctx.project_root.join("crates/daemon/src").to_string_lossy().into_owned();
        let request = ResolvedRequest {
            key: format!("search:lexical:SpawnAdmission:{live_path}:7"),
            kind: ResolvedRequestKind::Search {
                lane: "lexical".into(),
                query: "SpawnAdmission".into(),
                path_filter: Some(live_path.clone()),
                offset: 7,
            },
            contributions: Vec::new(),
        };
        let original = request.clone();
        let panel = PanelRoundInput {
            consult_id: consult.consult_id.clone(),
            round: 0,
            panel_json: context_window.map_or_else(|| "[]".into(), |window| {
                json!([{"routeKey":"mock/panel", "contextWindow":window, "maxOutputTokens":2048}]).to_string()
            }),
            runner_up_json: "[]".into(),
            admission_snapshot_ref: "frozen-merge-search".into(),
            shortfall_json: None,
            selection_meta_json: None,
        };
        let ConsultCasOutcome::Applied { phase_epoch } = runtime.store.enter_fanout(
            ConsultPhase::Classify, consult.phase_epoch, &panel, now_ms(),
        ).unwrap() else { panic!("fixture enters fanout") };
        let merge = MergeRoundInput {
            consult_id: consult.consult_id.clone(),
            round: 0,
            resolved_requests_json: serde_json::to_string(&vec![request.clone()]).unwrap(),
            budget_json: "{}".into(),
            requests: vec![RequestExecutionInput {
                request_key: request.key.clone(),
                kind: RequestKind::Interpretive,
            }],
        };
        assert!(matches!(runtime.store.enter_merge(
            ConsultPhase::Fanout, phase_epoch, &merge, now_ms(),
        ).unwrap(), ConsultCasOutcome::Applied { .. }));
        let snapshot = runtime.store.get_consult_snapshot(&consult.consult_id).unwrap().unwrap();
        let panel_reads = runtime.store.panel_round_history_reads_for_test();
        let package_reads = runtime.store.verdict_basis_reads_for_test()[2];
        let attempt = runtime.campaign.prepare_merge_gather_attempt(runtime.owned_campaign_ports(), &snapshot, &request).await.unwrap();
        assert_eq!(runtime.store.panel_round_history_reads_for_test() - panel_reads, 1);
        assert_eq!(runtime.store.verdict_basis_reads_for_test()[2] - package_reads, 1);
        let payload: Value = serde_json::from_str(&attempt.send_payload_json).unwrap();
        let prompt = payload["prompt"].as_str().unwrap();
        let expected_path = evidence_root.join("crates").join("daemon").join("src");
        let path_filter = format!("Path filter: Some({:?})", expected_path.to_str().unwrap());
        assert!(prompt.contains(&path_filter), "{prompt}");
        let pinned_short = short_evidence_sha(&pinned);
        let moved_short = short_evidence_sha(&moved);
        let expected_drift = format!("EVIDENCE DRIFT\nevidence pinned at {pinned_short}; refs/heads/evidence-live now {moved_short}; 1 of the files cited in evidence changed since\nfindings that cite evidence for CHANGED files must say \"as of {pinned_short}\" rather than present tense.");
        assert!(prompt.contains(&expected_drift), "{prompt}");
        for forbidden in [&live_path, runtime.core_ctx.project_root.to_str().unwrap()] {
            let quoted = format!("{forbidden:?}");
            assert!(!prompt.contains(quoted.trim_matches('"')), "{prompt}");
        }
        assert_eq!(attempt.subject_key, original.key);
        assert_eq!(attempt.attempt_id, consult_attempt_id(
            &consult.consult_id, ConsultPhase::Merge, snapshot.consult.round, &original.key, 1,
        ));
        assert_eq!(request, original);
        let stored = runtime.store.get_merge_round(&consult.consult_id, 0).unwrap().unwrap();
        assert_eq!(stored.resolved_requests_json, merge.resolved_requests_json);
        assert_eq!(runtime.store.list_request_executions(&consult.consult_id, 0).unwrap()[0].request_key, original.key);
        let context = consult_gather_registry_context(&attempt).unwrap();
        assert_eq!(context.gather_root.as_deref(), Some(evidence_root.as_path()));
        assert_eq!(context.git_head.as_deref(), Some(pinned.as_str()));
        let expected_remaining = context_window.map(|window| {
            let ceiling = prefrontal_campaign::consult::budget::seat("mock/panel", Some(window), Some(2048)).tokens;
            let package = render_consult_evidence_package(&snapshot.consult, &evidence, &evidence_root);
            assert!(!package.contains("previous evidence"));
            assert!(ceiling > estimate_tokens(&package));
            ceiling - estimate_tokens(&package)
        });
        assert_eq!(context.max_package_tokens, expected_remaining);
        runtime.campaign.reclaim_consult_evidence_worktree(&consult).await;
    }

    #[test]
    fn git_fact_option_looking_refs_and_paths_are_refused_by_name() {
        let root = prefrontal_test_support::scratch_root();
        for fact in ["blame", "diffstat", "commit", "diff", "show"] {
            let error = git_fact_draft(&root, fact, "--output=injected-output", None).unwrap_err();
            assert!(error.contains("--output=injected-output") && error.contains("refused"), "{error}");
            let error = git_fact_draft(&root, fact, "HEAD", Some("-file")).unwrap_err();
            assert!(error.contains("-file") && error.contains("refused"), "{error}");
        }
    }

    #[test]
    fn git_fact_normal_refs_and_paths_still_work_with_option_fences() {
        let repo = evidence_fixture_repository(&["Cargo.toml"]);
        let root = repo.path();
        for (fact, path) in [
            ("blame", Some("Cargo.toml")),
            ("diffstat", None),
            ("commit", Some("Cargo.toml")),
            ("commit", None),
        ] {
            let draft = git_fact_draft(&root, fact, "HEAD", path).unwrap();
            let value: Value = serde_json::from_str(&draft.unit_json).unwrap();
            assert_eq!(value["ref"], "HEAD");
            assert!(!value["text"].as_str().unwrap().trim().is_empty(), "{fact}: {value}");
        }
    }

    fn git_tip_only_evidence_repo() -> (Arc<ManagerRuntime>, String, String) {
        let runtime = runtime();
        let root = &runtime.core_ctx.project_root;
        let base = init_git_repo(root);
        std::fs::create_dir_all(root.join("src/tests")).unwrap();
        std::fs::write(root.join("src/gateway.rs"), "fn drained() { wait_for_puts(); }\n").unwrap();
        std::fs::write(root.join("src/tests/publication.rs"), "#[test]\nfn publication_is_bounded() { assert!(true); }\n").unwrap();
        for args in [vec!["add", "src"], vec!["commit", "-m", "metadata is not source code"]] {
            assert!(Command::new("git").args(args).current_dir(root).status().unwrap().success());
        }
        let tip = git_head_for_directory(root).unwrap();
        assert!(Command::new("git").args(["checkout", "--detach", &base]).current_dir(root).status().unwrap().success());
        assert!(!root.join("src/gateway.rs").exists());
        (runtime, base, tip)
    }

    #[test]
    fn git_diff_evidence_returns_requested_patch_for_tip_only_path() {
        let (runtime, base, tip) = git_tip_only_evidence_repo();
        let root = &runtime.core_ctx.project_root;
        let path = root.join("src/gateway.rs").to_string_lossy().into_owned();
        let range = format!("{base}..{tip}");
        let draft = git_fact_draft(root, "diff", &range, Some(&path)).unwrap();
        let value: Value = serde_json::from_str(&draft.unit_json).unwrap();
        assert_eq!(value["fact"], "diff");
        assert_eq!(value["ref"], range);
        let patch = value["text"].as_str().unwrap();
        assert!(patch.starts_with("diff --git a/src/gateway.rs b/src/gateway.rs"), "{patch}");
        assert!(patch.contains("+fn drained() { wait_for_puts(); }"), "{patch}");
        assert!(!patch.contains("metadata is not source code"));
        let unchanged = git_fact_draft(root, "diff", &format!("{base}..{base}"), Some(&path)).unwrap();
        assert_eq!(serde_json::from_str::<Value>(&unchanged.unit_json).unwrap()["text"], "");
    }

    #[test]
    fn git_show_evidence_reads_tip_blob_not_latest_commit_message() {
        let (runtime, _, tip) = git_tip_only_evidence_repo();
        let root = &runtime.core_ctx.project_root;
        let path = root.join("src/tests/publication.rs").to_string_lossy().into_owned();
        let draft = git_fact_draft(root, "show", &tip, Some(&path)).unwrap();
        let value: Value = serde_json::from_str(&draft.unit_json).unwrap();
        assert_eq!(value["kind"], "snippet");
        assert_eq!(value["path"], "src/tests/publication.rs");
        assert_eq!(value["text"], "#[test]\nfn publication_is_bounded() { assert!(true); }\n");
        assert_eq!(value["complete"], true);
        assert_eq!(value["fileTotalLines"], 2);
        assert_eq!(value["source"]["args"]["ref"], tip);
        assert!(!root.join("src/tests/publication.rs").exists());
    }

#[test]
    fn observe_run_row_preserves_reported_usage() {
        let row = observe_run_row(&prefrontal_core_store::ObserveRunRecord {
            ordinal: 1,
            kind: "gather".to_string(),
            run_key: "run".to_string(),
            session_id: "session".to_string(),
            project_root: "/repo".to_string(),
            model: "provider/model".to_string(),
            started_at_ms: 1,
            finished_at_ms: Some(2),
            state: "ok".to_string(),
            detail_json: json!({
                "usage": {
                    "input_tokens": 1,
                    "cached_input_tokens": 2,
                    "cache_write_tokens": 3,
                    "output_tokens": 4,
                    "reasoning_tokens": 5,
                }
            })
            .to_string(),
        });
        assert_eq!(row["usage"]["output_tokens"], json!(4));
    }

#[test]
    fn interpretation_and_omission_accept_synthetic_sources() {
        let allowed = allowed_source_tools(&["read", "grep", "record_evidence", "gather.context"]);
        let interp = draft(serde_json::json!({
            "kind": "interpretation",
            "requestAsUnderstood": "what the caller asked",
            "scopeResolved": ["src"],
            "source": { "tool": "user_request", "args": {} },
            "gatheredAtGitHead": "h",
        }));
        assert!(validate_evidence_draft_with_context(&interp, None, Some(&allowed)).is_ok());
        let omission = draft(serde_json::json!({
            "kind": "omission",
            "what": "skipped tests dir",
            "why": "budget",
            "detail": "step budget spent on src",
            "source": { "tool": "gatherer", "args": {} },
            "gatheredAtGitHead": "h",
        }));
        assert!(validate_evidence_draft_with_context(&omission, None, Some(&allowed)).is_ok());
        // A snippet still may NOT use a synthetic source.
        let snippet = draft(serde_json::json!({
            "kind": "snippet",
            "path": "src/a.rs", "lang": "rust", "startLine": 1, "endLine": 2,
            "contentSha256": "sha", "text": "x",
            "source": { "tool": "user_request", "args": {} },
            "gatheredAtGitHead": "h",
        }));
        assert!(validate_evidence_draft_with_context(&snippet, None, Some(&allowed)).is_err());
    }


#[test]
    fn evidence_drift_counts_only_changed_cited_files_and_is_absent_without_drift() {
        let runtime = runtime();
        init_git_repo(&runtime.core_ctx.project_root);
        let cited_path = runtime.core_ctx.project_root.join("src/cited.rs");
        let uncited_path = runtime.core_ctx.project_root.join("src/uncited.rs");
        std::fs::create_dir_all(cited_path.parent().unwrap()).unwrap();
        std::fs::write(&cited_path, "pub const VALUE: u8 = 1;\n").unwrap();
        std::fs::write(&uncited_path, "pub const OTHER: u8 = 1;\n").unwrap();
        let run_git = |args: &[&str]| {
            let status = Command::new("git")
                .arg("-C")
                .arg(&runtime.core_ctx.project_root)
                .args(args)
                .status()
                .expect("run git");
            assert!(status.success(), "git {args:?} failed");
        };
        run_git(&["add", "src/cited.rs", "src/uncited.rs"]);
        run_git(&["commit", "-m", "add evidence fixture"]);
        let evidence_head = git_head_for_directory(&runtime.core_ctx.project_root).unwrap();
        let mut consult = create_runtime_consult(&runtime, "ct-evidence-drift", &[]);
        runtime
            .store
            .pin_evidence_head_sha(&consult.consult_id, &evidence_head, now_ms())
            .unwrap();
        consult = runtime
            .store
            .get_consult(&consult.consult_id)
            .unwrap()
            .unwrap();
        let evidence = vec![EvidenceUnit {
            id: "ev-1".into(),
            payload: EvidencePayload::Snippet(SnippetEvidence {
                path: "src/cited.rs".into(),
                lang: "rust".into(),
                start_line: 1,
                end_line: 1,
                content_sha256: "fixture".into(),
                text: "pub const VALUE: u8 = 1;\n".into(),
                file_total_lines: 1,
                complete: Some(true),
                truncated: false,
                omitted_line_ranges: Vec::new(),
                source_sha256: None,
            }),
            source: EvidenceSource {
                tool: "read".into(),
                args: json!({"filePath": "src/cited.rs"}),
            },
            gathered_at_git_head: evidence_head.clone(),
            supersedes: Vec::new(),
        }];

        assert_eq!(evidence_drift_context(&consult, &evidence), None);
        let no_drift_round = SpecRoundRecord {
            campaign_id: consult.consult_id.clone(),
            round: 0,
            finding_counts_json: "{}".into(),
            findings_json: "[]".into(),
            accepted_sections_json: "{}".into(),
            validation_json: "{}".into(),
            aggregator_json: "{}".into(),
            created_at: now_ms(),
        };
        let no_drift_report = render_spec_evidence_snapshot(&consult, &[no_drift_round], None);
        assert!(!no_drift_report.contains("HEAD now"));

        std::fs::write(&cited_path, "pub const VALUE: u8 = 2;\n").unwrap();
        std::fs::write(&uncited_path, "pub const OTHER: u8 = 2;\n").unwrap();
        run_git(&["add", "src/cited.rs", "src/uncited.rs"]);
        run_git(&["commit", "-m", "move live head"]);
        let drift = evidence_drift_context(&consult, &evidence).expect("HEAD moved");
        assert!(drift
            .line
            .contains("1 of the files cited in evidence changed since"));
        assert!(drift.instruction.as_deref().is_some_and(
            |line| line.contains(&format!("as of {}", short_evidence_sha(&evidence_head)))
        ));

        let drift_round = SpecRoundRecord {
            campaign_id: consult.consult_id.clone(),
            round: 0,
            finding_counts_json: "{}".into(),
            findings_json: "[]".into(),
            accepted_sections_json: "{}".into(),
            validation_json: json!({"evidence_drift": drift.line.clone()}).to_string(),
            aggregator_json: "{}".into(),
            created_at: now_ms(),
        };
        let report = render_spec_evidence_snapshot(&consult, &[drift_round], Some(&drift));
        assert!(report.contains("1 of the files cited in evidence changed since"));
    }

#[test]
    fn evidence_drift_counts_a_renamed_cited_file_as_changed() {
        let runtime = runtime();
        init_git_repo(&runtime.core_ctx.project_root);
        let cited_path = runtime.core_ctx.project_root.join("src/before.rs");
        std::fs::create_dir_all(cited_path.parent().unwrap()).unwrap();
        std::fs::write(&cited_path, "pub const VALUE: u8 = 1;\n").unwrap();
        let run_git = |args: &[&str]| {
            let status = Command::new("git")
                .arg("-C")
                .arg(&runtime.core_ctx.project_root)
                .args(args)
                .status()
                .expect("run git");
            assert!(status.success(), "git {args:?} failed");
        };
        run_git(&["add", "src/before.rs"]);
        run_git(&["commit", "-m", "add cited file"]);
        let evidence_head = git_head_for_directory(&runtime.core_ctx.project_root).unwrap();
        let mut consult = create_runtime_consult(&runtime, "ct-evidence-rename", &[]);
        runtime
            .store
            .pin_evidence_head_sha(&consult.consult_id, &evidence_head, now_ms())
            .unwrap();
        consult = runtime
            .store
            .get_consult(&consult.consult_id)
            .unwrap()
            .unwrap();
        let evidence = vec![EvidenceUnit {
            id: "ev-1".into(),
            payload: EvidencePayload::Snippet(SnippetEvidence {
                path: "src/before.rs".into(),
                lang: "rust".into(),
                start_line: 1,
                end_line: 1,
                content_sha256: "fixture".into(),
                text: "pub const VALUE: u8 = 1;\n".into(),
                file_total_lines: 1,
                complete: Some(true),
                truncated: false,
                omitted_line_ranges: Vec::new(),
                source_sha256: None,
            }),
            source: EvidenceSource {
                tool: "read".into(),
                args: json!({"filePath": "src/before.rs"}),
            },
            gathered_at_git_head: evidence_head.clone(),
            supersedes: Vec::new(),
        }];

        // A pure rename with unchanged contents is exactly what git's rename
        // detection collapses to the destination name.
        run_git(&["mv", "src/before.rs", "src/after.rs"]);
        run_git(&["commit", "-m", "rename the cited file"]);
        let drift = evidence_drift_context(&consult, &evidence).expect("HEAD moved");
        assert!(
            drift.line.contains("1 of the files cited in evidence changed since"),
            "renamed-away citation must count as changed: {}",
            drift.line
        );
        assert!(drift.instruction.as_deref().is_some_and(
            |line| line.contains(&format!("as of {}", short_evidence_sha(&evidence_head)))
        ));
    }

#[test]
    fn evidence_drift_counts_a_non_ascii_cited_file_as_changed() {
        // git prints non-ASCII names as quoted octal unless asked for the
        // NUL-delimited form, and the quoted spelling never equals a citation.
        let runtime = runtime();
        init_git_repo(&runtime.core_ctx.project_root);
        let cited_path = runtime.core_ctx.project_root.join("src/s\u{f6}z.rs");
        std::fs::create_dir_all(cited_path.parent().unwrap()).unwrap();
        std::fs::write(&cited_path, "pub const VALUE: u8 = 1;\n").unwrap();
        let run_git = |args: &[&str]| {
            let status = Command::new("git")
                .arg("-C")
                .arg(&runtime.core_ctx.project_root)
                .args(args)
                .status()
                .expect("run git");
            assert!(status.success(), "git {args:?} failed");
        };
        run_git(&["add", "--", "src/söz.rs"]);
        run_git(&["commit", "-m", "add cited file"]);
        let evidence_head = git_head_for_directory(&runtime.core_ctx.project_root).unwrap();
        let mut consult = create_runtime_consult(&runtime, "ct-evidence-unicode", &[]);
        runtime
            .store
            .pin_evidence_head_sha(&consult.consult_id, &evidence_head, now_ms())
            .unwrap();
        consult = runtime
            .store
            .get_consult(&consult.consult_id)
            .unwrap()
            .unwrap();
        let evidence = vec![EvidenceUnit {
            id: "ev-1".into(),
            payload: EvidencePayload::Snippet(SnippetEvidence {
                path: "src/s\u{f6}z.rs".into(),
                lang: "rust".into(),
                start_line: 1,
                end_line: 1,
                content_sha256: "fixture".into(),
                text: "pub const VALUE: u8 = 1;\n".into(),
                file_total_lines: 1,
                complete: Some(true),
                truncated: false,
                omitted_line_ranges: Vec::new(),
                source_sha256: None,
            }),
            source: EvidenceSource {
                tool: "read".into(),
                args: json!({"filePath": "src/s\u{f6}z.rs"}),
            },
            gathered_at_git_head: evidence_head.clone(),
            supersedes: Vec::new(),
        }];

        std::fs::write(&cited_path, "pub const VALUE: u8 = 2;\n").unwrap();
        run_git(&["add", "--", "src/söz.rs"]);
        run_git(&["commit", "-m", "edit the cited file"]);
        let drift = evidence_drift_context(&consult, &evidence).expect("HEAD moved");
        assert!(
            drift.line.contains("1 of the files cited in evidence changed since"),
            "non-ASCII citation must count as changed: {}",
            drift.line
        );
        assert!(drift.instruction.as_deref().is_some_and(
            |line| line.contains(&format!("as of {}", short_evidence_sha(&evidence_head)))
        ));
    }

#[tokio::test]
    async fn initial_gather_root_uses_a_detached_fire_head_pin() {
        let runtime = runtime();
        let head = init_git_repo(&runtime.core_ctx.project_root);
        let consult = create_runtime_consult(&runtime, "ct-initial-gather-pin", &[]);

        let root = runtime.campaign.evidence_read_root(runtime.campaign_ports(), &consult).await.unwrap();
        assert_ne!(root, runtime.core_ctx.project_root);
        let stored = runtime
            .store
            .get_consult(&consult.consult_id)
            .unwrap()
            .unwrap();
        assert_eq!(stored.evidence_head_sha.as_deref(), Some(head.as_str()));
        assert_eq!(git_head_for_directory(&root).unwrap(), head);
        runtime.campaign.reclaim_consult_evidence_worktree(&consult).await;
    }

#[tokio::test]
    async fn delta_gather_root_reads_pinned_bytes_and_terminal_reclaim_writes_marker() {
        let runtime = runtime();
        init_git_repo(&runtime.core_ctx.project_root);
        let path = runtime.core_ctx.project_root.join("src/value.rs");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, "pub const VALUE: &str = \"pinned\";\n").unwrap();
        let run_git = |args: &[&str]| {
            let status = Command::new("git")
                .arg("-C")
                .arg(&runtime.core_ctx.project_root)
                .args(args)
                .status()
                .expect("run git");
            assert!(status.success(), "git {args:?} failed");
        };
        run_git(&["add", "src/value.rs"]);
        run_git(&["commit", "-m", "pin evidence bytes"]);
        let evidence_head = git_head_for_directory(&runtime.core_ctx.project_root).unwrap();
        let created = create_runtime_consult(&runtime, "ct-pinned-delta", &[]);
        runtime
            .store
            .pin_evidence_head_sha(&created.consult_id, &evidence_head, now_ms())
            .unwrap();

        std::fs::write(&path, "pub const VALUE: &str = \"live\";\n").unwrap();
        run_git(&["add", "src/value.rs"]);
        run_git(&["commit", "-m", "move live bytes"]);
        let consult = runtime
            .store
            .get_consult(&created.consult_id)
            .unwrap()
            .unwrap();
        let root = runtime.campaign.evidence_read_root(runtime.campaign_ports(), &consult).await.unwrap();
        assert_ne!(root, runtime.core_ctx.project_root);
        assert_eq!(
            std::fs::read_to_string(root.join("src/value.rs")).unwrap(),
            "pub const VALUE: &str = \"pinned\";\n"
        );
        let marker = crate::worktree::worktree_reclaimed_marker_path(&root.to_string_lossy());

        let snapshot = runtime
            .store
            .get_consult_snapshot(&created.consult_id)
            .unwrap()
            .unwrap();
        let outcome = runtime
            .campaign.terminalize_consult(runtime.owned_campaign_ports(), &snapshot, ConsultPhase::Failed, "canceled", None)
            .await
            .unwrap();
        assert!(matches!(outcome, ConsultCasOutcome::Applied { .. }));
        assert!(!root.exists());
        assert!(Path::new(&marker).exists());
    }

#[tokio::test]
    async fn evidence_worktree_failure_refuses_before_any_live_tree_fallback() {
        let runtime = runtime();
        let evidence_head = init_git_repo(&runtime.core_ctx.project_root);
        let created = create_runtime_consult(&runtime, "ct-mixed-snapshot", &[]);
        runtime
            .store
            .pin_evidence_head_sha(&created.consult_id, &evidence_head, now_ms())
            .unwrap();
        let consult = runtime
            .store
            .get_consult(&created.consult_id)
            .unwrap()
            .unwrap();

        crate::worktree::set_evidence_worktree_failure_for_test(
            Some(&consult.consult_id),
            Some("injected disk failure"),
        );
        let error = runtime.campaign.evidence_read_root(runtime.campaign_ports(), &consult).await.unwrap_err();
        crate::worktree::set_evidence_worktree_failure_for_test(None, None);
        assert_eq!(error.code, "executor_error");
        assert!(error.message.contains("injected disk failure"));
        assert!(error.message.contains("pinned evidence checkout"));

        let stored = runtime
            .store
            .get_consult(&consult.consult_id)
            .unwrap()
            .unwrap();
        assert!(stored.evidence_mixed_snapshot.is_none());
    }


#[test]
    fn gather_caller_directory_rejects_bound_project_mismatch() {
        let runtime = runtime();
        let root = runtime.core_ctx.project_root.join("caller-root");
        let other = runtime.core_ctx.project_root.join("other-root");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::create_dir_all(&other).unwrap();
        let error = canonical_gather_caller_directory(&other, &root).expect_err("mismatch");
        assert!(
            error.contains("requested root (callerDirectory)"),
            "{error}"
        );
        assert!(error.contains("bound root (project_root)"), "{error}");
        assert!(error.contains(&other.display().to_string()), "{error}");
        assert!(error.contains(&root.display().to_string()), "{error}");
        assert!(
            error.contains("remedy: bind gather.context with routeProjectRoot set to the requested callerDirectory"),
            "{error}"
        );
    }

// The caller names its project root through a Unix directory symlink.
#[cfg(unix)]
    #[test]
    fn gather_caller_directory_accepts_symlink_equal_project_root() {
        let runtime = runtime();
        let real = runtime.core_ctx.project_root.join("real-root");
        let link = runtime.core_ctx.project_root.join("link-root");
        std::fs::create_dir_all(&real).unwrap();
        std::os::unix::fs::symlink(&real, &link).unwrap();
        let canonical = canonical_gather_caller_directory(&link, &real).expect("symlink equal");
        assert_eq!(canonical, std::fs::canonicalize(&real).unwrap());
    }

#[test]
    fn git_dirty_for_directory_detects_uncommitted_changes_once() {
        let runtime = runtime();
        let repo = runtime.core_ctx.project_root.join("dirty-repo");
        init_git_repo(&repo);
        assert!(!git_dirty_for_directory(&repo).expect("clean status"));
        std::fs::write(repo.join("README.md"), "changed\n").unwrap();
        assert!(git_dirty_for_directory(&repo).expect("dirty status"));
    }

#[tokio::test]
    async fn catalog_read_times_out_unresponsive_socket() {
        let runtime = runtime();
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            if let Ok((_socket, _peer)) = listener.accept().await {
                tokio::time::sleep(Duration::from_secs(10)).await;
            }
        });
        let path = runtime.core_ctx.project_root.join("catalog-timeout.json");
        std::fs::write(
            &path,
            serde_json::to_vec(&json!({
                "schema": 1,
                "endpoints": [{ "host": addr.ip().to_string(), "port": addr.port() }],
                "key": vec![7u8; 32],
                "daemon_id": vec![0u8; 16],
                "pid": std::process::id(),
                "daemon_ver": "0.46.0",
            }))
            .unwrap(),
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        let started = Instant::now();
        let error = read_daemon_catalog_modules_once(&path)
            .await
            .expect_err("unresponsive socket should time out");
        assert_eq!(error.code, "executor_error");
        assert!(error.message.contains("timed out"), "{}", error.message);
        assert!(started.elapsed() < Duration::from_secs(5));
    }


#[test]
    fn a_finished_gather_run_marks_its_registered_session_ready_to_end() {
        let runtime = runtime();
        let incarnation = crate::entorhinal_session_sync::process_incarnation();
        crate::entorhinal_session_sync::record_registration(
            &runtime.store,
            "gather",
            "gather-hook",
            1,
        );
        let candidates = |runtime: &ManagerRuntime| {
            runtime
                .store
                .entorhinal_ephemeral_end_candidates(incarnation, 10, 10)
                .unwrap()
                .len()
        };
        let mut observed = ObserveRunGuard::start(
            runtime.store.clone(),
            "gather",
            "gather-hook".to_string(),
            "alfonso:gather-hook",
            &runtime.core_ctx.project_root,
            "mock/model",
            1,
        );
        assert_eq!(candidates(&runtime), 0, "a running gather stays open");
        observed.finish("ok", json!({}));
        assert_eq!(candidates(&runtime), 1);
    }


    // Both files describe the same fictional library. The old envelope must
    // fail on the unknown root field, not on the surrounding Markdown fence.
#[test]
    fn legacy_gather_envelope_records_decode_refusal() {
        let specimen = include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/gather/gather-reply-gemini-flash-2026-09-17.txt"
        ));
        let refusal = parse_gather_final_output(specimen).expect_err("old roots and units shape");
        assert_eq!(
            refusal.code,
            crate::gather::reply::GatherReplyRefusalCode::DecodeRefused
        );
        assert!(refusal.message.contains("unknown field `roots`"), "{refusal}");


    }

#[test]
    fn converted_gather_draft_decodes_all_units() {
        let draft = include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/gather/gather-reply-gemini-flash-2026-09-17.draft.json"
        ));
        let output = parse_gather_final_output(draft).expect("strict draft decodes");
        assert!(!output.interpretation.is_empty());
        assert_eq!(output.snippets.len(), 11);
        assert_eq!(output.answers.len(), 5);
        assert_eq!(output.answers[0].citations.len(), 4);
        assert_eq!(output.answers[4].citations.len(), 1);
        assert_eq!(output.omissions.len(), 1);
        assert!(output.unanswered.is_empty());
    }


#[test]
    fn reply_that_is_not_the_gather_shape_still_refuses_with_its_reason() {
        let missing = parse_gather_final_output("I ran out of time before writing the JSON.")
            .expect_err("prose without JSON is unreadable");
        assert_eq!(
            missing.code,
            crate::gather::reply::GatherReplyRefusalCode::MissingJson
        );
        assert!(missing.message.contains("did not contain a fenced JSON block"));

        let wrong_shape =
            parse_gather_final_output(r#"{"interpretation":"inspect","snippets":"none"}"#)
                .expect_err("snippets must be an array");
        assert_eq!(
            wrong_shape.code,
            crate::gather::reply::GatherReplyRefusalCode::DecodeRefused
        );
        assert!(wrong_shape.message.contains("invalid type"), "{wrong_shape}");
    }


#[test]
    fn unknown_nested_reply_key_names_the_refused_key() {
        let refusal = parse_gather_final_output(
            r#"{"interpretation":"inspect","snippets":[{"id":"s1","type":"file_snippet","path":"src/lib.rs","startLine":1,"endLine":2}],"omissions":[]}"#,
        )
        .expect_err("unknown snippet key must be refused");
        assert_eq!(
            refusal.code,
            crate::gather::reply::GatherReplyRefusalCode::DecodeRefused
        );
        assert!(refusal.message.contains("unknown field `type`"), "{refusal}");
    }

#[test]
    fn answerless_draft_accepts_optional_snippet_metadata() {
        let output = parse_gather_final_output(
            r#"{"interpretation":"inspect","snippets":[{"id":"s1","path":"src/lib.rs","startLine":1,"endLine":2}],"omissions":[]}"#,
        )
        .expect("answers, unanswered, language, and complete are optional");
        assert_eq!(output.snippets.len(), 1);
        assert_eq!(output.snippets[0].complete, None);
        assert!(output.answers.is_empty());
    }

#[test]
    fn merge_overlapping_snippets_collapses_contained_ranges() {
        let snippets = vec![
            GatherFinalSnippet {
                id: "snippet-1".to_string(),
                path: "src/pool.md".to_string(),
                start_line: 23,
                end_line: 112,
                language: None,
                complete: Some(false),
            },
            GatherFinalSnippet {
                id: "snippet-1".to_string(),
                path: "src/pool.md".to_string(),
                start_line: 68,
                end_line: 84,
                language: None,
                complete: Some(false),
            },
        ];
        let merged = merge_overlapping_snippets(snippets);
        assert_eq!(merged.len(), 1);
        assert_eq!(merged[0].path, "src/pool.md");
        assert_eq!(merged[0].start_line, 23);
        assert_eq!(merged[0].end_line, 112);
    }

#[test]
    fn merge_overlapping_snippets_collapses_adjacent_ranges() {
        // Gap of 1 line (20 -> 21 is adjacent; gap <= 1 means next.start <=
        // current.end + 2, so [10-20] + [21-30] merge into [10-30]).
        let snippets = vec![
            GatherFinalSnippet {
                id: "snippet-1".to_string(),
                path: "src/lib.rs".to_string(),
                start_line: 10,
                end_line: 20,
                language: None,
                complete: Some(false),
            },
            GatherFinalSnippet {
                id: "snippet-1".to_string(),
                path: "src/lib.rs".to_string(),
                start_line: 21,
                end_line: 30,
                language: None,
                complete: Some(false),
            },
        ];
        let merged = merge_overlapping_snippets(snippets);
        assert_eq!(merged.len(), 1);
        assert_eq!(merged[0].start_line, 10);
        assert_eq!(merged[0].end_line, 30);
    }

#[test]
    fn merge_overlapping_snippets_keeps_disjoint_ranges_separate() {
        let snippets = vec![
            GatherFinalSnippet {
                id: "snippet-1".to_string(),
                path: "src/lib.rs".to_string(),
                start_line: 10,
                end_line: 20,
                language: None,
                complete: Some(false),
            },
            GatherFinalSnippet {
                id: "snippet-1".to_string(),
                path: "src/lib.rs".to_string(),
                start_line: 50,
                end_line: 60,
                language: None,
                complete: Some(false),
            },
        ];
        let merged = merge_overlapping_snippets(snippets);
        assert_eq!(merged.len(), 2);
        assert_eq!(merged[0].start_line, 10);
        assert_eq!(merged[1].start_line, 50);
    }

#[test]
    fn merge_overlapping_snippets_preserves_first_appearance_order_across_paths() {
        // Two paths interleaved in the model output; merged units follow the
        // first appearance of each path.
        let snippets = vec![
            GatherFinalSnippet {
                id: "snippet-1".to_string(),
                path: "src/a.rs".to_string(),
                start_line: 1,
                end_line: 10,
                language: None,
                complete: Some(false),
            },
            GatherFinalSnippet {
                id: "snippet-1".to_string(),
                path: "src/b.rs".to_string(),
                start_line: 1,
                end_line: 5,
                language: None,
                complete: Some(false),
            },
            GatherFinalSnippet {
                id: "snippet-1".to_string(),
                path: "src/a.rs".to_string(),
                start_line: 5,
                end_line: 15,
                language: None,
                complete: Some(false),
            },
        ];
        let merged = merge_overlapping_snippets(snippets);
        assert_eq!(merged.len(), 2);
        assert_eq!(merged[0].path, "src/a.rs");
        assert_eq!(merged[0].start_line, 1);
        assert_eq!(merged[0].end_line, 15);
        assert_eq!(merged[1].path, "src/b.rs");
    }

#[test]
    fn ingest_gather_final_output_merges_overlapping_snippets_into_one_unit() {
        // Overlapping ranges for the same path: [23-112] and [68-84] must
        // produce ONE snippet unit spanning 23-112, not two.
        let root = prefrontal_test_support::scratch_root().join(format!(
            "alfonso-merge-ingest-{}-{}-{:?}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
            std::thread::current().id(),
        ));
        std::fs::create_dir_all(root.join("src")).unwrap();
        // 120 lines so 23-112 resolves cleanly.
        let content: String = (1..=120).map(|n| format!("line {n}\n")).collect();
        std::fs::write(root.join("src/pool.md"), content).unwrap();

        let git_head = "head-merge";
        let output = GatherFinalOutput {
            interpretation: "inspect the pool".to_string(),
            snippets: vec![
                GatherFinalSnippet {
                id: "snippet-1".to_string(),
                    path: "src/pool.md".to_string(),
                    start_line: 23,
                    end_line: 112,
                    language: None,
                    complete: Some(false),
                },
                GatherFinalSnippet {
                id: "snippet-1".to_string(),
                    path: "src/pool.md".to_string(),
                    start_line: 68,
                    end_line: 84,
                    language: None,
                    complete: Some(false),
                },
            ],
            omissions: Vec::new(),
            answers: Vec::new(),
            unanswered: Vec::new(),
        };

        let mut store = prefrontal_core::evidence::store::EvidenceStore::new();
        let mut deferred = Vec::new();
        ingest_gather_final_output_with(
            git_head,
            "inspect the pool",
            &["src/pool.md".to_string()],
            output,
            |draft| {
                // Resolve pointed snippets from the temp root, similar to how
                // the main evidence-recording path loads snippet content from
                // the gather root when the model sends a pointer (no text).
                let mut draft = draft;
                if let EvidencePayload::Snippet(snippet) = &mut draft.payload {
                    if snippet.text.trim().is_empty() {
                        let (text, actual_end) = read_snippet_from_root(
                            &root,
                            &snippet.path,
                            snippet.start_line,
                            snippet.end_line,
                            None,
                        )?;
                        snippet.text = text;
                        snippet.end_line = actual_end;
                    }
                }
                draft.fill_derived_fields(git_head);
                store
                    .append(draft)
                    .map_err(|e| EvidenceRuntimeError::Invalid(e.to_string()))?;
                Ok(())
            },
            &mut deferred,
        );

        let snippet_units: Vec<_> = store
            .units()
            .iter()
            .filter(|u| matches!(u.payload, EvidencePayload::Snippet(_)))
            .collect();
        assert_eq!(
            snippet_units.len(),
            1,
            "overlapping snippets merge into one unit"
        );
        if let EvidencePayload::Snippet(snippet) = &snippet_units[0].payload {
            assert_eq!(snippet.start_line, 23);
            assert_eq!(snippet.end_line, 112);
        } else {
            panic!("expected snippet payload");
        }
    }


#[test]
    fn pointed_snippet_resolves_text_from_gather_root_and_rejects_escape() {
        let runtime = runtime();
        let root = runtime.core_ctx.project_root.join("point-repo");
        std::fs::create_dir_all(root.join("src")).unwrap();
        std::fs::write(root.join("src/lib.rs"), "line one\nline two\nline three\n").unwrap();
        let session_id = "gather-point-session";
        runtime
            .campaign.gather_evidence
            .open_for_session(
                session_id,
                "gather-point",
                Some("head-point".to_string()),
                Some(BTreeSet::from(["read".to_string()])),
                Some(root.clone()),
            )
            .expect("open gather");
        let pointed = serde_json::from_value::<EvidenceUnitDraft>(serde_json::json!({
            "kind": "snippet",
            "path": "src/lib.rs",
            "startLine": 2,
            "endLine": 3,
            "source": { "tool": "read", "args": { "filePath": "src/lib.rs" } },
        }))
        .expect("draft");
        let unit = runtime
            .campaign.record_evidence_for_session(session_id, pointed)
            .expect("pointed snippet resolves");
        match &unit.payload {
            EvidencePayload::Snippet(snippet) => {
                assert_eq!(snippet.text, "line two\nline three\n");
                assert!(!snippet.content_sha256.is_empty());
                assert_eq!(snippet.lang, "rust");
            }
            other => panic!("expected snippet, got {other:?}"),
        }
        let escape = serde_json::from_value::<EvidenceUnitDraft>(serde_json::json!({
            "kind": "snippet",
            "path": "../../../etc/hosts",
            "startLine": 1,
            "endLine": 1,
            "source": { "tool": "read", "args": {} },
        }))
        .expect("draft");
        let err = runtime
            .campaign.record_evidence_for_session(session_id, escape)
            .expect_err("escape rejected")
            .to_string();
        assert!(
            err.contains("escapes") || err.contains("could not be resolved"),
            "{err}"
        );
    }

    fn write_two_crate_workspace(root: &std::path::Path, both_have_lib: bool, alpha_has_ask: bool) {
        std::fs::create_dir_all(root.join("crates/alpha/src")).unwrap();
        std::fs::create_dir_all(root.join("crates/beta/src")).unwrap();
        std::fs::write(
            root.join("Cargo.toml"),
            "[workspace]\nmembers = [\"crates/*\"]\n",
        )
        .unwrap();
        // Cargo counts a glob match as a member only when it holds a manifest.
        for member in ["alpha", "beta"] {
            std::fs::write(
                root.join(format!("crates/{member}/Cargo.toml")),
                format!("[package]\nname = \"{member}\"\n"),
            )
            .unwrap();
        }
        if alpha_has_ask {
            std::fs::write(
                root.join("crates/alpha/src/ask.rs"),
                "fn ask() {}\nline two\nline three\n",
            )
            .unwrap();
        }
        if both_have_lib {
            std::fs::write(
                root.join("crates/alpha/src/lib.rs"),
                "alpha lib\nline two\nline three\n",
            )
            .unwrap();
            std::fs::write(
                root.join("crates/beta/src/lib.rs"),
                "beta lib\nline two\nline three\n",
            )
            .unwrap();
        } else {
            std::fs::write(
                root.join("crates/beta/src/lib.rs"),
                "beta only\nline two\nline three\n",
            )
            .unwrap();
        }
    }

    fn pointed_snippet_draft(path: &str, start_line: u32, end_line: u32) -> EvidenceUnitDraft {
        serde_json::from_value::<EvidenceUnitDraft>(serde_json::json!({
            "kind": "snippet",
            "path": path,
            "startLine": start_line,
            "endLine": end_line,
            "source": { "tool": "read", "args": { "filePath": path } },
        }))
        .expect("pointed snippet draft")
    }

    fn open_pointed_gather(
        runtime: &ManagerRuntime,
        session_id: &str,
        gather_id: &str,
        root: std::path::PathBuf,
    ) {
        runtime
            .campaign.gather_evidence
            .open_for_session(
                session_id,
                gather_id,
                Some("head-crate-relative".to_string()),
                Some(BTreeSet::from(["read".to_string(), "gather.context".to_string()])),
                Some(root),
            )
            .expect("open gather");
    }

#[test]
    fn active_gather_discovers_workspace_members_once_for_its_lifetime() {
        let runtime = runtime();
        let root = runtime.core_ctx.project_root.join("member-cache-workspace");
        write_two_crate_workspace(&root, false, true);
        open_pointed_gather(&*runtime, "gather-member-cache", "gather-member-cache", root.clone());
        let first = runtime
            .campaign.record_evidence_for_session("gather-member-cache", pointed_snippet_draft("src/ask.rs", 1, 3))
            .expect("first crate-relative snippet resolves");
        assert_eq!(
            first.source.args.get("resolvedVia").and_then(Value::as_str),
            Some("crates/alpha")
        );

        // The manifest now declares no members. The open gather keeps the
        // members it discovered for its first citation instead of reading the
        // manifest again, so a second citation still rebases onto beta.
        std::fs::write(root.join("Cargo.toml"), "[workspace]\nmembers = []\n").unwrap();
        let second = runtime
            .campaign.record_evidence_for_session("gather-member-cache", pointed_snippet_draft("src/lib.rs", 1, 3))
            .expect("members discovered earlier in the gather are reused");
        assert_eq!(
            second.source.args.get("resolvedVia").and_then(Value::as_str),
            Some("crates/beta")
        );
        runtime
            .campaign.gather_evidence
            .close_for_session("gather-member-cache")
            .expect("the first gather was open");

        // A new gather discovers members afresh and sees the emptied manifest.
        open_pointed_gather(&*runtime, "gather-member-cache-2", "gather-member-cache-2", root);
        let err = runtime
            .campaign.record_evidence_for_session("gather-member-cache-2", pointed_snippet_draft("src/lib.rs", 1, 3))
            .expect_err("a new gather reads the current manifest")
            .to_string();
        assert!(err.contains("could not be resolved under the gather root"), "{err}");
    }

#[test]
    fn workspace_members_follow_cargo_manifest_semantics() {
        let runtime = runtime();
        let root = runtime.core_ctx.project_root.join("cargo-semantics-workspace");
        for (member, manifest) in [
            ("crates/alpha", true),
            ("crates/alpine", true),
            ("crates/alto-notes", false),
            ("tools/gen", true),
        ] {
            std::fs::create_dir_all(root.join(member).join("src")).unwrap();
            if member.starts_with("crates/") {
                std::fs::write(root.join(member).join("src/ask.rs"), format!("{member}\n"))
                    .unwrap();
            }
            if manifest {
                std::fs::write(root.join(member).join("Cargo.toml"), "[package]\nname = \"m\"\n")
                    .unwrap();
            }
        }
        // A single-quoted literal string, a glob matching part of a directory
        // name, a multi-line array with comments holding quotes and brackets,
        // and an exclude list.
        std::fs::write(
            root.join("Cargo.toml"),
            "[package]\nname = \"root\"\n\n[workspace]\n# \"members\" ] are listed below\nmembers = [\n    'crates/al*', # \"quoted\" ]\n    \"tools/gen\",\n]\nexclude = [\"crates/alpine\"]\n",
        )
        .unwrap();

        assert_eq!(
            cargo_workspace_member_dirs(&root),
            vec!["crates/alpha".to_string(), "tools/gen".to_string()],
            "alpine is excluded and alto-notes has no manifest"
        );
        let resolved = read_snippet_from_root_with_metadata(&root, "src/ask.rs", 1, 1, None)
            .expect("crates/alpha is the only member holding src/ask.rs");
        assert_eq!(resolved.resolved_path, "crates/alpha/src/ask.rs");
    }

#[test]
    fn crate_relative_snippet_resolves_via_the_only_workspace_member() {
        let runtime = runtime();
        let root = runtime.core_ctx.project_root.join("one-ask-workspace");
        write_two_crate_workspace(&root, false, true);
        open_pointed_gather(&*runtime, "gather-one-ask", "gather-one-ask", root.clone());
        let unit = runtime
            .campaign.record_evidence_for_session(
                "gather-one-ask",
                pointed_snippet_draft("src/ask.rs", 1, 3),
            )
            .expect("crate-relative snippet resolves");
        let EvidencePayload::Snippet(snippet) = &unit.payload else {
            panic!("expected snippet payload");
        };
        assert_eq!(snippet.path, "crates/alpha/src/ask.rs");
        assert_eq!(snippet.text, "fn ask() {}\nline two\nline three\n");
        assert_eq!(
            unit.source.args.get("resolvedVia").and_then(Value::as_str),
            Some("crates/alpha")
        );
        let rendered = prefrontal_core::evidence::render::render_package(&[unit.clone()]);
        assert!(
            rendered.contains("fn ask() {}"),
            "package must render the resolved body: {rendered}"
        );
        assert!(
            rendered.contains("crates/alpha/src/ask.rs"),
            "package must name the member path: {rendered}"
        );
    }

#[test]
    fn crate_relative_snippet_is_refused_when_two_members_match() {
        let runtime = runtime();
        let root = runtime.core_ctx.project_root.join("ambiguous-lib-workspace");
        write_two_crate_workspace(&root, true, false);
        open_pointed_gather(
            &*runtime,
            "gather-ambiguous-lib",
            "gather-ambiguous-lib",
            root.clone(),
        );
        let err = runtime
            .campaign.record_evidence_for_session(
                "gather-ambiguous-lib",
                pointed_snippet_draft("src/lib.rs", 1, 3),
            )
            .expect_err("ambiguous crate-relative snippet must not pick a winner")
            .to_string();
        assert!(err.contains("ambiguous"), "{err}");
        assert!(err.contains("crates/alpha/src/lib.rs"), "{err}");
        assert!(err.contains("crates/beta/src/lib.rs"), "{err}");

        let git_head = "head-ambiguous";
        let output = GatherFinalOutput {
            interpretation: "inspect lib".to_string(),
            snippets: vec![GatherFinalSnippet {
                id: "snippet-1".to_string(),
                path: "src/lib.rs".to_string(),
                start_line: 1,
                end_line: 3,
                language: None,
                complete: Some(false),
            }],
            omissions: Vec::new(),
            answers: Vec::new(),
            unanswered: Vec::new(),
        };
        let mut store = prefrontal_core::evidence::store::EvidenceStore::new();
        let mut deferred = Vec::new();
        ingest_gather_final_output_with(
            git_head,
            "inspect lib",
            &["src/lib.rs".to_string()],
            output,
            |draft| {
                let mut draft = draft;
                if let EvidencePayload::Snippet(snippet) = &mut draft.payload {
                    if snippet.text.trim().is_empty() {
                        let (text, actual_end) = read_snippet_from_root(
                            &root,
                            &snippet.path,
                            snippet.start_line,
                            snippet.end_line,
                            None,
                        )?;
                        snippet.text = text;
                        snippet.end_line = actual_end;
                    }
                }
                draft.fill_derived_fields(git_head);
                store
                    .append(draft)
                    .map_err(|e| EvidenceRuntimeError::Invalid(e.to_string()))?;
                Ok(())
            },
            &mut deferred,
        );
        let units = {
            let mut units = store.units().to_vec();
            inject_deferred_omissions(&mut units, deferred);
            units
        };
        assert!(
            units
                .iter()
                .all(|unit| !matches!(unit.payload, EvidencePayload::Snippet(_))),
            "ambiguous citation must not render a snippet body"
        );
        let omission = units.iter().find_map(|unit| match &unit.payload {
            EvidencePayload::Omission(omission) => Some(omission),
            _ => None,
        });
        let omission = omission.expect("ambiguous citation becomes an omission");
        assert!(omission.what.starts_with("unresolvable snippet src/lib.rs:1-3"));
        assert!(omission.detail.contains("crates/alpha/src/lib.rs"), "{}", omission.detail);
        assert!(omission.detail.contains("crates/beta/src/lib.rs"), "{}", omission.detail);
        let rendered = prefrontal_core::evidence::render::render_package(&units);
        assert!(!rendered.contains("alpha lib"), "{rendered}");
        assert!(!rendered.contains("beta lib"), "{rendered}");
    }

#[test]
    fn root_relative_snippet_is_not_rewritten_when_a_member_also_has_the_path() {
        let runtime = runtime();
        let root = runtime.core_ctx.project_root.join("root-wins-workspace");
        write_two_crate_workspace(&root, true, false);
        std::fs::create_dir_all(root.join("src")).unwrap();
        std::fs::write(root.join("src/lib.rs"), "root lib\nline two\nline three\n").unwrap();
        open_pointed_gather(&*runtime, "gather-root-wins", "gather-root-wins", root);
        let unit = runtime
            .campaign.record_evidence_for_session(
                "gather-root-wins",
                pointed_snippet_draft("src/lib.rs", 1, 3),
            )
            .expect("root-relative citation resolves at the root");
        let EvidencePayload::Snippet(snippet) = &unit.payload else {
            panic!("expected snippet payload");
        };
        assert_eq!(snippet.path, "src/lib.rs");
        assert_eq!(snippet.text, "root lib\nline two\nline three\n");
        assert!(unit.source.args.get("resolvedVia").is_none());
    }

#[test]
    fn missing_snippet_stays_unresolvable_with_todays_wording() {
        let runtime = runtime();
        let root = runtime.core_ctx.project_root.join("missing-snippet-workspace");
        write_two_crate_workspace(&root, false, false);
        open_pointed_gather(
            &*runtime,
            "gather-missing-snippet",
            "gather-missing-snippet",
            root.clone(),
        );
        let err = runtime
            .campaign.record_evidence_for_session(
                "gather-missing-snippet",
                pointed_snippet_draft("src/nope.rs", 1, 3),
            )
            .expect_err("missing path stays unresolvable")
            .to_string();
        assert!(
            err.contains("snippet path src/nope.rs could not be resolved under the gather root"),
            "{err}"
        );

        let git_head = "head-missing";
        let output = GatherFinalOutput {
            interpretation: "inspect missing".to_string(),
            snippets: vec![GatherFinalSnippet {
                id: "snippet-1".to_string(),
                path: "src/nope.rs".to_string(),
                start_line: 1,
                end_line: 3,
                language: None,
                complete: Some(false),
            }],
            omissions: Vec::new(),
            answers: Vec::new(),
            unanswered: Vec::new(),
        };
        let mut store = prefrontal_core::evidence::store::EvidenceStore::new();
        let mut deferred = Vec::new();
        ingest_gather_final_output_with(
            git_head,
            "inspect missing",
            &["src/nope.rs".to_string()],
            output,
            |draft| {
                let mut draft = draft;
                if let EvidencePayload::Snippet(snippet) = &mut draft.payload {
                    if snippet.text.trim().is_empty() {
                        let (text, actual_end) = read_snippet_from_root(
                            &root,
                            &snippet.path,
                            snippet.start_line,
                            snippet.end_line,
                            None,
                        )?;
                        snippet.text = text;
                        snippet.end_line = actual_end;
                    }
                }
                draft.fill_derived_fields(git_head);
                store
                    .append(draft)
                    .map_err(|e| EvidenceRuntimeError::Invalid(e.to_string()))?;
                Ok(())
            },
            &mut deferred,
        );
        let units = {
            let mut units = store.units().to_vec();
            inject_deferred_omissions(&mut units, deferred);
            units
        };
        let omission = units.iter().find_map(|unit| match &unit.payload {
            EvidencePayload::Omission(omission) => Some(omission),
            _ => None,
        });
        let omission = omission.expect("missing path becomes an unresolvable omission");
        assert_eq!(omission.what, "unresolvable snippet src/nope.rs:1-3");
        assert!(
            omission
                .detail
                .contains("snippet path src/nope.rs could not be resolved under the gather root"),
            "{}",
            omission.detail
        );
    }



#[test]
    fn pasted_trailing_newline_snippet_uses_mechanical_total_and_renders_complete_extent() {
        let runtime = runtime();
        let root = runtime.core_ctx.project_root.join("pasted-total-repo");
        std::fs::create_dir_all(root.join("src")).unwrap();
        let content: String = (1..=41).map(|line| format!("line {line}\n")).collect();
        assert_eq!(content.lines().count(), 41, "fixture ends with a newline");
        std::fs::write(root.join("src/lib.rs"), &content).unwrap();

        let session_id = "gather-pasted-total-session";
        runtime
            .campaign.gather_evidence
            .open_for_session(
                session_id,
                "gather-pasted-total",
                Some("head-pasted-total".to_string()),
                Some(BTreeSet::from(["read".to_string()])),
                Some(root),
            )
            .expect("open gather");
        let mut draft = snippet_draft("read", "model-head", &content);
        if let EvidencePayload::Snippet(snippet) = &mut draft.payload {
            snippet.end_line = 41;
            snippet.file_total_lines = 42;
            snippet.complete = Some(true);
        }

        let unit = runtime
            .campaign.record_evidence_for_session(session_id, draft)
            .expect("pasted snippet recorded");
        let EvidencePayload::Snippet(snippet) = &unit.payload else {
            panic!("expected snippet payload");
        };
        assert_eq!(snippet.file_total_lines, 41);
        assert_eq!(snippet.complete, Some(true));
        let rendered = prefrontal_core::evidence::render::render_package(&[unit]);
        assert!(
            rendered.contains("**Extent: COMPLETE — entire file, 41 total lines.**"),
            "{rendered}"
        );
        assert!(!rendered.contains("**Extent: INCOMPLETE"), "{rendered}");
    }

#[test]
    fn consult_prepare_keeps_partial_pasted_snippet_incomplete() {
        let runtime = runtime();
        let root = runtime.core_ctx.project_root.join("consult-pasted-partial-repo");
        std::fs::create_dir_all(root.join("src")).unwrap();
        let content: String = (1..=41).map(|line| format!("line {line}\n")).collect();
        std::fs::write(root.join("src/lib.rs"), &content).unwrap();
        let context = ConsultGatherRegistryContext {
            excluded_prefixes: Vec::new(),
            frozen_excerpts: Vec::new(),
            git_head: None,
            gather_root: Some(root),
            allowed_source_tools: Some(BTreeSet::from(["read".to_string()])),
            max_package_tokens: None,
        };
        let mut draft = snippet_draft("read", "model-head", &content);
        if let EvidencePayload::Snippet(snippet) = &mut draft.payload {
            snippet.end_line = 20;
            snippet.file_total_lines = 42;
            snippet.complete = Some(false);
            snippet.text = content
                .lines()
                .take(20)
                .map(|line| format!("{line}\n"))
                .collect();
        }

        let prepared = prepare_consult_evidence_drafts(&context, draft).expect("prepare snippet");
        let prepared_draft = &prepared[0].0;
        let EvidencePayload::Snippet(snippet) = &prepared_draft.payload else {
            panic!("expected snippet payload");
        };
        assert_eq!(snippet.file_total_lines, 41);
        assert_eq!(snippet.complete, Some(false));
        let mut store = prefrontal_core::evidence::store::EvidenceStore::new();
        let unit = store
            .append(prepared_draft.clone())
            .expect("append snippet");
        let rendered = prefrontal_core::evidence::render::render_package(&[unit]);
        assert!(
            rendered.contains("**Extent: INCOMPLETE — showing lines 1-20 of 41 total lines.**"),
            "{rendered}"
        );
        assert!(!rendered.contains("**Extent: COMPLETE"), "{rendered}");
    }

#[test]
    fn consult_prepare_keeps_unreadable_pasted_snippet_byte_identical() {
        let runtime = runtime();
        let root = runtime.core_ctx.project_root.join("consult-pasted-unreadable-repo");
        std::fs::create_dir_all(&root).unwrap();
        let context = ConsultGatherRegistryContext {
            excluded_prefixes: Vec::new(),
            frozen_excerpts: Vec::new(),
            git_head: None,
            gather_root: Some(root),
            allowed_source_tools: Some(BTreeSet::from(["read".to_string()])),
            max_package_tokens: None,
        };
        let mut draft = snippet_draft("read", "model-head", "model-supplied bytes\n");
        if let EvidencePayload::Snippet(snippet) = &mut draft.payload {
            snippet.path = "src/missing.rs".to_string();
            snippet.end_line = 41;
            snippet.file_total_lines = 42;
            snippet.complete = Some(false);
        }
        let original = draft.clone();

        let prepared = prepare_consult_evidence_drafts(&context, draft).expect("fallback draft");
        assert_eq!(prepared.len(), 1);
        assert_eq!(prepared[0].0, original);
    }

#[test]
    fn include_units_bypass_the_per_read_snippet_ceiling() {
        let text = "dense included ruling\n".repeat(500);
        let context = ConsultGatherRegistryContext {
            excluded_prefixes: Vec::new(),
            frozen_excerpts: Vec::new(),
            git_head: Some("include-head".to_string()),
            gather_root: None,
            allowed_source_tools: Some(BTreeSet::from(["evidence.include".to_string()])),
            max_package_tokens: Some(500),
        };
        let draft = EvidenceUnitDraft {
            payload: EvidencePayload::Include(
                prefrontal_core::evidence::types::IncludeEvidence {
                    path: "docs/rulings.md".to_string(),
                    sha256: sha256_bytes(text.as_bytes()),
                    bytes: text.len() as u64,
                    text: text.clone(),
                    truncated: false,
                    placed_bytes: Some(text.len() as u64),
                },
            ),
            source: EvidenceSource {
                tool: "evidence.include".to_string(),
                args: json!({ "path": "docs/rulings.md" }),
            },
            gathered_at_git_head: "include-head".to_string(),
            supersedes: Vec::new(),
        };

        let prepared = prepare_consult_evidence_drafts(&context, draft).unwrap();
        assert_eq!(prepared.len(), 1);
        let EvidencePayload::Include(include) = &prepared[0].0.payload else {
            panic!("expected include evidence");
        };
        assert_eq!(include.text, text);
        assert_eq!(include.placed_bytes, Some(text.len() as u64));
        assert!(!include.truncated);
    }

#[test]
    fn pointed_oversize_snippet_splits_into_contiguous_units_and_renders() {
        let runtime = runtime();
        let root = runtime.core_ctx.project_root.join("oversize-point-repo");
        std::fs::create_dir_all(root.join("src")).unwrap();
        let content: String = (1..=190)
            .map(|line| format!("line-{line:04}: {}\n", "x".repeat(90)))
            .collect();
        assert!(content.len() > RECORD_EVIDENCE_TEXT_FIELD_LIMIT);
        std::fs::write(root.join("src/lib.rs"), &content).unwrap();

        let session_id = "gather-oversize-point-session";
        runtime
            .campaign.gather_evidence
            .open_for_session(
                session_id,
                "gather-oversize-point",
                Some("head-oversize-point".to_string()),
                Some(BTreeSet::from(["read".to_string()])),
                Some(root.clone()),
            )
            .expect("open gather");
        let pointed = serde_json::from_value::<EvidenceUnitDraft>(serde_json::json!({
            "kind": "snippet",
            "path": "src/lib.rs",
            "startLine": 1,
            "endLine": 190,
            "source": { "tool": "read", "args": { "filePath": "src/lib.rs" } },
        }))
        .unwrap();
        let first = runtime
            .campaign.record_evidence_for_session(session_id, pointed)
            .expect("oversize pointed snippet is split");
        let units = runtime
            .campaign.gather_evidence
            .units(session_id)
            .expect("gather remains open");
        let snippets: Vec<_> = units
            .iter()
            .filter_map(|unit| match &unit.payload {
                EvidencePayload::Snippet(snippet) => Some((unit, snippet)),
                _ => None,
            })
            .collect();
        assert_eq!(snippets.len(), 2, "resolved bytes are split, not skipped");
        assert_eq!(first.id, snippets[0].0.id);
        assert_eq!(snippets[0].1.start_line, 1);
        assert_eq!(snippets[0].1.end_line + 1, snippets[1].1.start_line);
        assert_eq!(snippets[1].1.end_line, 190);
        assert!(snippets
            .iter()
            .all(|(_, snippet)| snippet.text.len() <= RECORD_EVIDENCE_TEXT_FIELD_LIMIT));
        let resolved_text = snippets
            .iter()
            .map(|(_, snippet)| snippet.text.as_str())
            .collect::<String>();
        assert_eq!(resolved_text, content);

        let rendered = prefrontal_core::evidence::render::render_package(&units);
        assert_eq!(rendered.matches("### File `src/lib.rs`").count(), 1);
        assert!(rendered.contains("#### ev-1 lines 1-"));
        assert!(rendered.contains("#### ev-2 lines "));
        assert!(rendered.contains("line-0001"));
        assert!(rendered.contains("line-0190"));
        assert!(!rendered.contains("16KiB"));
        assert!(!rendered.contains(TRUNCATION_MARKER_PREFIX));
    }

#[test]
    fn pointed_single_oversize_line_is_truncated_once_with_marker() {
        let runtime = runtime();
        let root = runtime.core_ctx.project_root.join("oversize-line-repo");
        std::fs::create_dir_all(root.join("src")).unwrap();
        std::fs::write(
            root.join("src/lib.rs"),
            format!("{}\n", "z".repeat(RECORD_EVIDENCE_TEXT_FIELD_LIMIT + 100)),
        )
        .unwrap();
        let session_id = "gather-oversize-line-session";
        runtime
            .campaign.gather_evidence
            .open_for_session(
                session_id,
                "gather-oversize-line",
                Some("head-oversize-line".to_string()),
                Some(BTreeSet::from(["read".to_string()])),
                Some(root),
            )
            .unwrap();
        let pointed = serde_json::from_value::<EvidenceUnitDraft>(serde_json::json!({
            "kind": "snippet",
            "path": "src/lib.rs",
            "startLine": 1,
            "endLine": 1,
            "source": { "tool": "read", "args": { "filePath": "src/lib.rs" } },
        }))
        .unwrap();
        runtime
            .campaign.record_evidence_for_session(session_id, pointed)
            .expect("long pointed line is packaged safely");
        let units = runtime.campaign.gather_evidence.units(session_id).unwrap();
        let snippets: Vec<_> = units
            .iter()
            .filter_map(|unit| match &unit.payload {
                EvidencePayload::Snippet(snippet) => Some(snippet),
                _ => None,
            })
            .collect();
        assert_eq!(
            snippets.len(),
            1,
            "a long line must not cause an empty split loop"
        );
        assert_eq!(snippets[0].end_line, 1);
        assert!(snippets[0].text.len() <= RECORD_EVIDENCE_TEXT_FIELD_LIMIT);
        assert!(snippets[0].text.contains(TRUNCATION_MARKER_PREFIX));
        assert!(snippets[0].truncated);
        assert_eq!(
            snippets[0].omitted_line_ranges,
            vec![LineRange {
                start_line: 1,
                end_line: 1,
            }]
        );
        let rendered = prefrontal_core::evidence::render::render_package(&units);
        assert!(rendered.contains("[TRUNCATED: lines 1-1 omitted"));
        assert!(units.iter().any(|unit| matches!(
            &unit.payload,
            EvidencePayload::Omission(omission) if omission.why == OmissionWhy::Budget
        )));
    }

#[test]
    fn snippet_read_memory_follows_the_snippet_budget_not_the_file_size() {
        let runtime = runtime();
        let root = runtime.core_ctx.project_root.join("large-source-repo");
        std::fs::create_dir_all(root.join("generated")).unwrap();
        let line = format!("{}\n", "x".repeat(63));
        let line_count = 256 * 1024;
        let content = line.repeat(line_count);
        std::fs::write(root.join("generated/big.txt"), &content).unwrap();
        let expected_sha = {
            use sha2::Digest;
            sha2::Sha256::digest(content.as_bytes())
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>()
        };
        drop(content);

        let (resolved, peak) = crate::test_heap::peak_heap_bytes(|| {
            read_snippet_from_root_with_metadata(&root, "generated/big.txt", 1, 3, None)
        });
        let resolved = resolved.expect("three lines of a 16 MiB file");
        assert_eq!(resolved.text, line.repeat(3));
        assert_eq!(resolved.total_lines, line_count);
        assert_eq!(resolved.source_sha256, expected_sha);
        // Holding the whole 16 MiB file would blow far past this; a streamed
        // read needs only the reader's buffer, the current line and the snippet.
        assert!(
            peak < 1024 * 1024,
            "reading three lines held {peak} heap bytes at once"
        );
    }

#[test]
    fn snippet_line_stream_splits_hashes_and_checks_utf8_like_a_whole_string() {
        let inputs: [&[u8]; 12] = [
            b"",
            b"a",
            b"a\n",
            b"a\r\n",
            b"a\r",
            b"\n\n",
            b"\r\n",
            b"a\r\rb\r\nc",
            "\u{e9}\r\n\u{fc}\u{20ac}".as_bytes(),
            b"x\ny\r\nz\n",
            b"ab\rc\n\r",
            "\u{1f600}\n\u{1f600}\u{1f600}".as_bytes(),
        ];
        for input in inputs {
            let text = std::str::from_utf8(input).unwrap();
            let expected = text.lines().collect::<Vec<_>>();
            let expected_sha = {
                use sha2::Digest;
                sha2::Sha256::digest(input)
                    .iter()
                    .map(|byte| format!("{byte:02x}"))
                    .collect::<String>()
            };
            // Tiny read buffers cut lines, `\r\n` pairs and characters apart.
            for capacity in 1..=5 {
                let mut lines =
                    SnippetLines::new(std::io::BufReader::with_capacity(capacity, input));
                let mut seen = Vec::new();
                while let Some(line) = lines.next_line(usize::MAX).unwrap() {
                    assert_eq!(line.kept.len(), line.len, "{text:?} at capacity {capacity}");
                    seen.push(String::from_utf8(line.kept).unwrap());
                }
                assert_eq!(seen, expected, "{text:?} at capacity {capacity}");
                assert_eq!(lines.finish().unwrap(), expected_sha, "{text:?}");
            }
        }

        // The snippet manifest stores this digest beside each read and compares it later,
        // so pin the historic lowercase-hex bytes for one input rather than only comparing
        // against a digest formatted the same way inside the test.
        let mut pinned = SnippetLines::new(std::io::BufReader::new(&b"x\ny\r\nz\n"[..]));
        while pinned.next_line(usize::MAX).unwrap().is_some() {}
        assert_eq!(
            pinned.finish().unwrap(),
            "64affaee7d60c620eb4cffaf84afe933667925436b7e8d13c14efe6b02bc0e00"
        );

        let mut capped = SnippetLines::new(std::io::BufReader::with_capacity(2, &b"abcdef\r\ng"[..]));
        let line = capped.next_line(3).unwrap().unwrap();
        assert_eq!((line.kept.as_slice(), line.len), (&b"abc"[..], 6));

        for invalid in [&b"ok\n\xe2\x82"[..], &b"\xe2\x28\xa1\n"[..], &b"a\n\xff"[..]] {
            for capacity in 1..=4 {
                let mut lines =
                    SnippetLines::new(std::io::BufReader::with_capacity(capacity, invalid));
                let outcome = (|| {
                    while lines.next_line(usize::MAX)?.is_some() {}
                    lines.finish()
                })();
                let error = outcome.expect_err("invalid UTF-8 is refused");
                assert_eq!(error.kind(), std::io::ErrorKind::InvalidData, "{invalid:?}");
            }
        }
    }

#[test]
    fn deterministic_snippet_reads_use_token_budget_with_a_hard_line_guard() {
        let runtime = runtime();
        let root = runtime.core_ctx.project_root.join("bounded-read-repo");
        std::fs::create_dir_all(root.join("src")).unwrap();
        std::fs::write(root.join("src/lib.rs"), "abcd\n".repeat(300)).unwrap();

        let (line_capped, actual_end) =
            read_snippet_from_root(&root, "src/lib.rs", 1, 300, None).unwrap();
        assert_eq!(actual_end, 300);
        assert!(line_capped.ends_with("line 300\n") || line_capped.ends_with("abcd\n"));

        let (token_capped, token_end) =
            read_snippet_from_root(&root, "src/lib.rs", 1, 300, Some(2)).unwrap();
        assert!(token_capped.starts_with("abcd"));
        assert!(token_capped.contains(TRUNCATION_MARKER_PREFIX));
        assert_eq!(token_end, 1);
    }

#[test]
    fn audit_budget_does_not_cut_a_313_line_file_at_the_old_200_line_cap() {
        let runtime = runtime();
        let root = runtime.core_ctx.project_root.join("audit-read-repo");
        std::fs::create_dir_all(root.join("docs")).unwrap();
        let mut lines = (1..=313)
            .map(|line| format!("normal line {line}"))
            .collect::<Vec<_>>();
        lines[120] = "x".repeat(9_000);
        std::fs::write(root.join("docs/contract.md"), lines.join("\n") + "\n").unwrap();

        let (text, actual_end) = read_snippet_from_root(
            &root,
            "docs/contract.md",
            1,
            313,
            Some(snippet_token_ceiling(48_000, None) as u32),
        )
        .unwrap();
        assert_eq!(actual_end, 313);
        assert!(text.contains("normal line 313"));
        assert!(!text.contains(TRUNCATION_MARKER_PREFIX));

        let (tiny, _) =
            read_snippet_from_root(&root, "docs/contract.md", 1, 313, Some(500)).unwrap();
        assert!(tiny.contains("[truncated at line "));
        assert!(tiny.contains("of 313"));
        assert!(tiny.contains("expand_around"));
    }

#[test]
    fn gather_canary_rejection_is_counted_without_recording() {
        let runtime = runtime();
        let session_id = "gather-canary-session";
        runtime
            .campaign.gather_evidence
            .open_for_session(
                session_id,
                "gather-canary",
                Some("head-canary".to_string()),
                None,
                None,
            )
            .expect("open gather");
        assert_eq!(
            runtime
                .campaign.gather_evidence
                .reject_active_gather_canary(session_id)
                .unwrap(),
            1
        );
        assert_eq!(
            runtime
                .campaign.gather_evidence
                .reject_active_gather_canary(session_id)
                .unwrap(),
            2
        );
        let closed = runtime
            .campaign.gather_evidence
            .close_for_session(session_id)
            .expect("closed gather");
        assert!(closed.units.is_empty());
        assert_eq!(closed.canary_rejections, 2);
    }

#[test]
    fn record_evidence_rejects_wrong_head_oversized_text_and_undeclared_tool() {
        let runtime = runtime();
        let session_id = "gather-validate-session";
        runtime
            .campaign.gather_evidence
            .open_for_session(
                session_id,
                "gather-validate",
                Some("expected-head".to_string()),
                Some(BTreeSet::from(["read".to_string()])),
                None,
            )
            .expect("open gather");

        // Contract diet: the module stamps the gather head over whatever the model sent:
        // a mismatched (or absent) head is corrected, not rejected.
        let stamped = runtime
            .campaign.record_evidence_for_session(session_id, snippet_draft("read", "wrong-head", "ok"))
            .expect("model-supplied head is overwritten, unit accepted");
        assert_eq!(stamped.gathered_at_git_head, "expected-head");
        if let EvidencePayload::Snippet(snippet) = &stamped.payload {
            assert!(
                !snippet.content_sha256.is_empty() && snippet.content_sha256 != "sha",
                "sha must be module-computed from text, got {}",
                snippet.content_sha256
            );
        } else {
            panic!("expected snippet payload");
        }

        let wrong_tool = runtime
            .campaign.record_evidence_for_session(session_id, snippet_draft("grep", "expected-head", "ok"))
            .expect_err("undeclared tool rejected")
            .to_string();
        assert!(wrong_tool.contains("source.tool 'grep'"), "{wrong_tool}");

        let oversized = "x".repeat(RECORD_EVIDENCE_TEXT_FIELD_LIMIT + 1);
        let over_cap = runtime
            .campaign.record_evidence_for_session(
                session_id,
                snippet_draft("read", "expected-head", &oversized),
            )
            .expect_err("oversized text rejected")
            .to_string();
        assert!(over_cap.contains("16KiB"), "{over_cap}");
    }

    };
}

gather_evidence_manager_tests_items!();

macro_rules! gather_evidence_manager_tests_helpers {
    () => {
fn inject_deferred_omissions(units: &mut Vec<EvidenceUnit>, drafts: Vec<EvidenceUnitDraft>) {
    for draft in drafts {
        let id = format!("ev-{}", units.len() + 1);
        units.push(EvidenceUnit::from_draft(id, draft));
    }
}
pub(crate) fn assistant_message(text: &str) -> CanonicalMessage {
        CanonicalMessage { notice: false, message_id: None,
            role: "assistant".to_string(),
            parts: vec![CanonicalPart::Text {
                text: text.to_string(),
            }],
            created_at: 0,
            completed_at: None,
            seq: None,
            is_compaction: false,
            error: None,
        }
    }

/// Commit just the source inputs the test needs, independent of the checkout's history.
pub(crate) fn evidence_fixture_repository(files: &[&str]) -> prefrontal_test_support::ScratchDir {
    let fixture = prefrontal_test_support::ScratchDir::new("ev");
    init_git_repo(fixture.path());
    if !files.is_empty() {
        let source = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        for file in files {
            let target = fixture.path().join(file);
            std::fs::create_dir_all(target.parent().unwrap()).unwrap();
            std::fs::copy(source.join(file), target).unwrap();
        }
        for args in [
            &["add", "--", "."][..],
            &["commit", "-qm", "fixture evidence inputs"][..],
        ] {
            let output = prefrontal_process::native_git_command()
                .current_dir(fixture.path())
                .args(args)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "git {args:?}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
        }
    }
    fixture
}

pub(crate) fn init_git_repo(dir: &std::path::Path) -> String {
        std::fs::create_dir_all(dir).unwrap();
        assert!(!dir.join(".git").exists(), "fixture must not reuse a Git repository");
        std::fs::write(dir.join("README.md"), "test\n").unwrap();
        let run = |args: &[&str]| {
            let status = Command::git()
                .arg("-C")
                .arg(prefrontal_process::git_path(dir).as_ref())
                .args(args)
                .status()
                .expect("run git");
            assert!(status.success(), "git {args:?} failed");
        };
        // Name the branch: `git init` otherwise takes `init.defaultBranch` from the machine,
        // and the tests that check out `main` by name would fail wherever it is something
        // else.
        run(&["-c", "core.autocrlf=false", "init", "-b", "main"]);
        // Pinned checkouts must preserve the LF bytes written by the fixture.
        run(&["config", "--local", "core.autocrlf", "false"]);
        // Fixture checkouts also run plain Git as a stand-in for worker tools.
        #[cfg(windows)]
        run(&["config", "core.longpaths", "true"]);
        run(&["config", "user.email", "alfonso-test@example.com"]);
        run(&["config", "user.name", "Alfonso Test"]);
        run(&["add", "README.md"]);
        run(&["commit", "-m", "init"]);
        git_head_for_directory(dir).expect("git head")
    }

/// A spec campaign fires only in a repository with a commit.
pub(crate) fn ensure_git_repo(dir: &std::path::Path) {
        if !dir.join(".git").exists() {
            init_git_repo(dir);
        }
    }

pub(crate) fn snippet_draft(tool: &str, head: &str, text: &str) -> EvidenceUnitDraft {
        EvidenceUnitDraft {
            payload: EvidencePayload::Snippet(prefrontal_core::evidence::types::SnippetEvidence {
                path: "src/lib.rs".to_string(),
                lang: "rust".to_string(),
                start_line: 1,
                end_line: 1,
                content_sha256: "abc123".to_string(),
                text: text.to_string(),
                file_total_lines: 0,
                complete: Some(false),
                truncated: false,
                omitted_line_ranges: Vec::new(),
                source_sha256: None,
            }),
            source: EvidenceSource {
                tool: tool.to_string(),
                args: json!({ "path": "src/lib.rs" }),
            },
            gathered_at_git_head: head.to_string(),
            supersedes: Vec::new(),
        }
    }
    };
}

gather_evidence_manager_tests_helpers!();

macro_rules! gather_evidence_manager_runtime_behavior_tests_items {
    () => {
#[tokio::test]
    async fn named_file_empty_gather_stops_before_panel_fanout() {
        let (runtime, _routing) = runtime_with_seated_panel(&[("mock/a", Some(1_000_000)), ("mock/b", Some(1_000_000)), ("mock/c", Some(1_000_000))]);
        let consult = create_runtime_consult(&runtime, "ct-evidence-starved", &[]);
        let plan: Value = serde_json::from_str(CONSERVATIVE_REQUESTED_PLAN_JSON).unwrap();
        let classify = runtime
            .campaign.prepare_consult_attempt(
                runtime.owned_campaign_ports(),
                &consult,
                ConsultPhase::Classify,
                -1,
                "",
                1,
                "mock/model",
                json!({}),
                "classify".into(),
                None,
                Value::Array(Vec::new()),
                None,
                None,
            )
            .unwrap();
        runtime
            .store
            .transition_llm_attempt(
                &classify.attempt_id,
                prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                now_ms(),
            )
            .unwrap();
        runtime
            .store
            .record_classify_result(
                &classify.attempt_id,
                Some(&plan.to_string()),
                None,
                false,
                now_ms(),
            )
            .unwrap();
        runtime
            .store
            .record_executable_plan(&consult.consult_id, 0, &plan.to_string(), now_ms())
            .unwrap();
        runtime.campaign.drive_consult(runtime.owned_campaign_ports(), &consult.consult_id).await;
        let conn = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "UPDATE consult SET gather_done_at=?1, resolved_scope_json=?2 WHERE consult_id=?3",
            rusqlite::params![
                now_ms(),
                json!({"paths":["src/named.rs"]}).to_string(),
                consult.consult_id
            ],
        )
        .unwrap();
        drop(conn);
        runtime.expire_consult_drive_retry_for_tests(&consult.consult_id);
        runtime.campaign.drive_consult(runtime.owned_campaign_ports(), &consult.consult_id).await;

        let snapshot = runtime
            .store
            .get_consult_snapshot(&consult.consult_id)
            .unwrap()
            .unwrap();
        assert_eq!(
            snapshot.consult.terminal_reason.as_deref(),
            Some("evidence_starved")
        );
        assert!(snapshot.synthesis_result.is_none());
        assert!(snapshot
            .attempts
            .iter()
            .all(|attempt| attempt.phase != ConsultPhase::Fanout));
        let output = std::fs::read_to_string(
            runtime.core_ctx
                .project_root
                .join(".cortexkit/prefrontal/task-outputs/consult-ct-evidence-starved.md"),
        )
        .unwrap();
        assert!(output.starts_with(
            "Reviewed by 0 of 3 planned models. mock/a was chosen but never ran. mock/b was chosen but never ran. mock/c was chosen but never ran.\n# Athena consult ct-evidence-starved ended in phase failed (evidence_starved)"
        ), "{output}");
        assert!(output.contains("Round-zero gathering produced zero evidence units"));
        assert!(!output.contains("## Member verdicts"));
    }

#[test]
    fn frozen_includes_reserve_dense_tokens_before_gatherer_reads() {
        let runtime = runtime();
        let mut consult = create_runtime_consult(&runtime, "ct-include-budget-reservation", &[]);
        consult.evidence_includes_json = serde_json::to_string(&vec![
            EvidenceIncludeRecord {
                foreign: None,
                selection: None,
                path: "first.md".to_string(),
                sha256: "a".repeat(64),
                bytes: 10,
                file_sha256: None,
                file_bytes: None,
                placed_bytes: Some(10),
                prompt_named: false,
                image: false,
                skip_reason: None,
            },
            EvidenceIncludeRecord {
                foreign: None,
                selection: None,
                path: "second.md".to_string(),
                sha256: "b".repeat(64),
                bytes: 7,
                file_sha256: None,
                file_bytes: None,
                placed_bytes: Some(7),
                prompt_named: false,
                image: false,
                skip_reason: None,
            },
        ])
        .unwrap();
        let reserved = recorded_include_token_estimate(&consult).unwrap();
        assert_eq!(reserved, 7, "each include reserves ceil(bytes / 3) tokens");
        let context = ConsultGatherRegistryContext {
            excluded_prefixes: Vec::new(),
            frozen_excerpts: Vec::new(),
            git_head: Some("head".to_string()),
            gather_root: None,
            allowed_source_tools: None,
            max_package_tokens: Some(100 - reserved),
        };
        let encoded = consult_gather_context_json(&context, Some(100)).unwrap();
        let encoded: Value = serde_json::from_str(&encoded).unwrap();
        assert_eq!(encoded["maxPackageTokens"], 93);
        assert_eq!(encoded["packageBudgetTokens"], 100);
    }

#[tokio::test]
    async fn gather_exhausts_three_routes_before_degrading() {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let runtime = runtime_with_cooldown_recorder(recorder.clone());
        let consult = create_runtime_consult(&runtime, "ct-gather-exhaust", &[]);
        let classify = runtime
            .campaign.prepare_consult_attempt(
                runtime.owned_campaign_ports(),
                &consult,
                ConsultPhase::Classify,
                -1,
                "",
                1,
                "mock/classifier",
                json!({}),
                "classify".into(),
                None,
                Value::Array(Vec::new()),
                None,
                None,
            )
            .unwrap();
        runtime
            .store
            .transition_llm_attempt(
                &classify.attempt_id,
                prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                2,
            )
            .unwrap();
        runtime
            .store
            .record_classify_result(
                &classify.attempt_id,
                Some(CONSERVATIVE_REQUESTED_PLAN_JSON),
                None,
                false,
                3,
            )
            .unwrap();
        runtime
            .store
            .transition_consult(
                &consult.consult_id,
                ConsultPhase::Classify,
                consult.phase_epoch,
                ConsultPhase::Gather,
                -1,
                4,
            )
            .unwrap();
        let gather_consult = runtime
            .store
            .get_consult(&consult.consult_id)
            .unwrap()
            .unwrap();
        let first = runtime
            .campaign.prepare_consult_attempt(
                runtime.owned_campaign_ports(),
                &gather_consult,
                ConsultPhase::Gather,
                -1,
                "",
                1,
                "mock/one",
                json!({}),
                "gather".into(),
                None,
                Value::Array(Vec::new()),
                None,
                None,
            )
            .unwrap();
        let current = drive_failed_consult_through_route_retries(
            &runtime,
            &recorder,
            &consult.consult_id,
            ConsultPhase::Gather,
            first,
        )
        .await;
        runtime
            .store
            .fail_llm_attempt_send(&current.attempt_id, "{}", 20)
            .unwrap();
        let snapshot = runtime
            .store
            .get_consult_snapshot(&consult.consult_id)
            .unwrap()
            .unwrap();
        assert!(runtime.campaign.drive_consult_gather(runtime.owned_campaign_ports(), &snapshot).await.unwrap());
        assert!(
            runtime
                .store
                .get_consult(&consult.consult_id)
                .unwrap()
                .unwrap()
                .gatherer_failed
        );
        assert_eq!(
            runtime
                .store
                .get_consult_snapshot(&consult.consult_id)
                .unwrap()
                .unwrap()
                .attempts
                .iter()
                .filter(|attempt| attempt.phase == ConsultPhase::Gather)
                .count(),
            3
        );
    }

    fn sent_consult_gather(runtime: &Arc<ManagerRuntime>, consult_id: &str) -> prefrontal_core::consult::types::LlmAttemptRecord {
        let git_head = init_git_repo(&runtime.core_ctx.project_root);
        let consult = create_runtime_consult(runtime, consult_id, &[]);
        runtime
            .store
            .transition_consult(
                &consult.consult_id,
                ConsultPhase::Classify,
                consult.phase_epoch,
                ConsultPhase::Gather,
                -1,
                2,
            )
            .unwrap();
        let gather_consult = runtime
            .store
            .get_consult(&consult.consult_id)
            .unwrap()
            .unwrap();
        let attempt = runtime
            .campaign.prepare_consult_attempt(
                runtime.owned_campaign_ports(),
                &gather_consult,
                ConsultPhase::Gather,
                -1,
                "",
                1,
                "mock/model",
                json!({}),
                "gather".into(),
                None,
                Value::Array(Vec::new()),
                None,
                Some(
                    serde_json::to_string(&ConsultGatherRegistryContext {
                        excluded_prefixes: Vec::new(),
                        frozen_excerpts: Vec::new(),
                        git_head: Some(git_head),
                        gather_root: Some(runtime.core_ctx.project_root.clone()),
                        allowed_source_tools: Some(BTreeSet::from([
                            "read".to_string(),
                            "gather.context".to_string(),
                        ])),
                        max_package_tokens: None,
                    })
                    .unwrap(),
                ),
            )
            .unwrap();
        runtime
            .store
            .transition_llm_attempt(
                &attempt.attempt_id,
                prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                3,
            )
            .unwrap();
        runtime.store.get_llm_attempt(&attempt.attempt_id).unwrap().unwrap()
    }

#[test]
    fn record_evidence_reuses_normalized_staging_but_preserves_new_content_and_provenance() {
        use crate::runtime_tests::spec_campaign::gather_evidence::snippet_draft;

        let runtime = runtime();
        let attempt = sent_consult_gather(&runtime, "ct-repeat-evidence");
        let session = prefrontal_base::llm_runner_consumer::service_items::gather_wire_session(&attempt.session_id);
        let record = |key, draft| runtime.campaign.record_evidence_for_tool_call(
            runtime.campaign_ports(), &session, Some(key), draft,
        ).unwrap();
        let original = snippet_draft("read", "supplied-head", "const A: i32 = 1;");
        assert_eq!(record("first", original.clone()), "staging-1");
        let mut repeated = original.clone();
        repeated.gathered_at_git_head = "another-supplied-head".into();
        let EvidencePayload::Snippet(snippet) = &mut repeated.payload else { unreachable!() };
        snippet.content_sha256 = "another-supplied-digest".into();
        assert_eq!(record("repeat", repeated), "staging-1");
        assert_eq!(record("changed-text", snippet_draft("read", "supplied-head", "const A: i32 = 2;")), "staging-2");
        let mut new_source = original;
        new_source.source.args["endLine"] = json!(2);
        assert_eq!(record("changed-source", new_source), "staging-3");
        assert_eq!(runtime.store.list_evidence_staging(&attempt.attempt_id).unwrap().len(), 3);
        for key in ["first", "repeat", "changed-text", "changed-source"] {
            assert!(!runtime.store.observe_evidence_tool_call(&attempt.attempt_id, key, now_ms()).unwrap());
        }
    }

#[test]
    fn consult_gather_final_json_publishes_atomically_and_replays_once() {
        let runtime = runtime();
        let sent = sent_consult_gather(&runtime, "ct-final-json");
        let text = json!({
            "interpretation": "The caller asked for consult evidence.",
            "snippets": [{ "id": "readme", "path": "README.md", "startLine": 1, "endLine": 1, "complete": true }],
            "omissions": []
        })
        .to_string();
        assert!(!runtime.campaign.harvest_consult_gather_final_json(runtime.campaign_ports(), &sent, "not JSON", 3));
        assert!(runtime
            .store
            .list_evidence_staging(&sent.attempt_id)
            .unwrap()
            .is_empty());
        assert!(runtime.campaign.harvest_consult_gather_final_json(runtime.campaign_ports(), &sent, &text, 4));
        let evidence = runtime
            .store
            .list_consult_evidence(&sent.consult_id, None)
            .unwrap();
        assert_eq!(evidence.len(), 2);
        assert_eq!(evidence[0].kind, "interpretation");
        let snippet: Value = serde_json::from_str(&evidence[1].unit_json).unwrap();
        assert_eq!(snippet["text"], "test\n");
        let settled = runtime
            .store
            .get_consult(&sent.consult_id)
            .unwrap()
            .unwrap();
        assert_eq!(settled.gather_done_at, Some(4));
        assert!(!settled.gatherer_failed);

        assert!(runtime.campaign.harvest_consult_gather_final_json(runtime.campaign_ports(), &sent, &text, 5));
        assert_eq!(
            runtime
                .store
                .list_consult_evidence(&sent.consult_id, None)
                .unwrap()
                .len(),
            2
        );
    }

#[test]
    fn spec_gather_drops_an_excluded_copy_even_when_the_seat_cites_it() {
        const NAMED: &str = "crates/mc-module/src/x.rs";
        const EXCLUDED: &str = "crates_old/mc-module/src/x.rs";
        const NEIGHBOR: &str = "crates_oldish/mc-module/src/x.rs";
        let runtime = runtime();
        let root = &runtime.core_ctx.project_root;
        for (path, text) in [(NAMED, "// live\n"), (EXCLUDED, "// archived\n"), (NEIGHBOR, "// neighbor\n")] {
            let file = root.join(path);
            std::fs::create_dir_all(file.parent().unwrap()).unwrap();
            std::fs::write(file, text).unwrap();
        }
        std::fs::write(root.join("draft.md"), format!("---\nevidence:\n  exclude: [crates_old/]\n---\n\nReview `{NAMED}`.\n")).unwrap();
        let mut sent = sent_consult_gather(&runtime, "ct-excluded-copy");
        let mut context: Value = serde_json::from_str(sent.registry_context_json.as_deref().unwrap()).unwrap();
        context["excludedPrefixes"] = json!(["crates_old"]);
        sent.registry_context_json = Some(context.to_string());
        let text = json!({
            "interpretation": "Compare the two copies.",
            "snippets": [
                { "id": "live", "path": NAMED, "startLine": 1, "endLine": 1 },
                { "id": "old", "path": EXCLUDED, "startLine": 1, "endLine": 1 },
                { "id": "outside", "path": NEIGHBOR, "startLine": 1, "endLine": 1 },
                { "id": "readme", "path": "README.md", "startLine": 1, "endLine": 1 }
            ],
            "omissions": []
        });
        assert!(runtime.campaign.harvest_consult_gather_final_json(runtime.campaign_ports(), &sent, &text.to_string(), 4));
        let evidence = runtime.store.list_consult_evidence(&sent.consult_id, None).unwrap();
        let paths = evidence.iter().filter(|unit| unit.kind == "snippet").map(|unit| {
            serde_json::from_str::<Value>(&unit.unit_json).unwrap()["path"].as_str().unwrap().to_string()
        }).collect::<Vec<_>>();
        assert_eq!(paths, [NAMED, NEIGHBOR, "README.md"]);
        let units = evidence.iter().map(|record| prefrontal_core::consult::evidence_record_to_unit(record).unwrap()).collect::<Vec<_>>();
        assert!(units.iter().any(|unit| unit.kind() == "omission" && unit.source.args["excludedEvidencePath"] == EXCLUDED));

        let mut consult = runtime.store.get_consult(&sent.consult_id).unwrap().unwrap();
        consult.prompt_json = json!({"draftEvidencePaths": {
            "namedFiles": [NAMED], "namedFolders": ["crates/mc-module"],
            "missingPaths": [], "excludedPrefixes": ["crates_old"]
        }}).to_string();
        let package = prefrontal_campaign::gather_evidence::runtime::render_consult_evidence_package(&consult, &units, root);
        assert!(package.starts_with("> **Evidence warning:** 2 of 3 excerpts come from outside"), "{package}");
        assert!(package.contains("**Evidence note:** 1 cited excerpts were dropped"), "{package}");
        let two_excerpts = units.into_iter().filter(|unit| unit.kind() == "snippet").take(2).collect::<Vec<_>>();
        let package = prefrontal_campaign::gather_evidence::runtime::render_consult_evidence_package(&consult, &two_excerpts, root);
        assert!(!package.contains("Evidence warning"), "exactly half outside must not warn: {package}");
    }

/// An omission carrying a member the contract does not name (here `"path_note": ""`) does
/// not cost the whole gather: the reply publishes, and the dropped member is recorded on the
/// attempt row so the repair stays visible.
#[test]
    fn consult_gather_final_json_with_an_unknown_omission_member_publishes_and_records_the_repair() {
        let runtime = runtime();
        let git_head = init_git_repo(&runtime.core_ctx.project_root);
        let consult = create_runtime_consult(&runtime, "ct-final-json-repair", &[]);
        runtime
            .store
            .transition_consult(
                &consult.consult_id,
                ConsultPhase::Classify,
                consult.phase_epoch,
                ConsultPhase::Gather,
                -1,
                2,
            )
            .unwrap();
        let gather_consult = runtime
            .store
            .get_consult(&consult.consult_id)
            .unwrap()
            .unwrap();
        let attempt = runtime
            .campaign.prepare_consult_attempt(
                runtime.owned_campaign_ports(),
                &gather_consult,
                ConsultPhase::Gather,
                -1,
                "",
                1,
                "mock/model",
                json!({}),
                "gather".into(),
                None,
                Value::Array(Vec::new()),
                None,
                Some(
                    serde_json::to_string(&ConsultGatherRegistryContext {
                        excluded_prefixes: Vec::new(),
                        frozen_excerpts: Vec::new(),
                        git_head: Some(git_head),
                        gather_root: Some(runtime.core_ctx.project_root.clone()),
                        allowed_source_tools: Some(BTreeSet::from([
                            "read".to_string(),
                            "gather.context".to_string(),
                        ])),
                        max_package_tokens: None,
                    })
                    .unwrap(),
                ),
            )
            .unwrap();
        runtime
            .store
            .transition_llm_attempt(
                &attempt.attempt_id,
                prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                3,
            )
            .unwrap();
        let text = json!({
            "interpretation": "The caller asked for consult evidence.",
            "snippets": [{ "id": "readme", "path": "README.md", "startLine": 1, "endLine": 1, "complete": true }],
            "omissions": [{
                "id": "om-later",
                "path_note": "",
                "what": "The rest of the tree",
                "why": "budget",
                "detail": "Not read."
            }]
        })
        .to_string();
        let sent = runtime
            .store
            .get_llm_attempt(&attempt.attempt_id)
            .unwrap()
            .unwrap();
        assert!(runtime.campaign.harvest_consult_gather_final_json(runtime.campaign_ports(), &sent, &text, 4));
        let settled = runtime
            .store
            .get_consult(&consult.consult_id)
            .unwrap()
            .unwrap();
        assert_eq!(settled.gather_done_at, Some(4));
        let recorded: Value = serde_json::from_str(
            &runtime
                .store
                .get_llm_attempt(&attempt.attempt_id)
                .unwrap()
                .unwrap()
                .error_json
                .expect("the repair is recorded on the attempt"),
        )
        .unwrap();
        assert_eq!(
            recorded,
            json!({
                "code": "gather_reply_repaired",
                "dropped_omission_fields": 1,
                "fields": [{"omission": "om-later", "field": "path_note"}],
            })
        );
    }
    };
}

pub(crate) use gather_evidence_manager_runtime_behavior_tests_items;

macro_rules! gather_evidence_manager_athena_v2_driver_tests_items {
    () => {
use $crate::runtime_tests::spec_campaign::gather_evidence::evidence_fixture_repository;

#[test]
    fn delta_gather_prompt_is_prose_with_no_arbitration_bookkeeping() {
        // The MERGE delta-gather prompt must not dump the ResolvedRequest JSON (dedup key,
        // member ids, ordinals, priorities, null max_tokens) at the gatherer: internal
        // bookkeeping a cheap model cannot use.
        let request = ResolvedRequest {
            key: "search:semantic:outcome_pending".into(),
            kind: ResolvedRequestKind::Search {path_filter: None, offset: 0,
                lane: "semantic".into(),
                query: "outcome_pending OR ADMITTED-unsettled crash-recovery vector".into(),
            },
            contributions: vec![RequestContribution {
                member_id: "slot1:anthropic/claude-opus-4-8".into(),
                ordinal: 2,
                priority: RequestPriority::Useful,
                expected_discriminant: Some(
                    "Any fixture row that exercises a remint against an ADMITTED-but-unsettled row"
                        .into(),
                ),
                max_tokens: None,
            }],
        };
        let prompt = delta_gather_prompt(&request);
        assert!(prompt.contains("semantic search"));
        assert!(prompt.contains("outcome_pending OR ADMITTED-unsettled crash-recovery vector"));
        assert!(prompt.contains("The panel needs this to decide"));
        assert!(prompt.contains("exercises a remint"));
        for bookkeeping in [
            "member_id",
            "ordinal",
            "priority",
            "max_tokens",
            "\"kind\"",
            "slot1:",
        ] {
            assert!(
                !prompt.contains(bookkeeping),
                "prompt leaked {bookkeeping}: {prompt}"
            );
        }

        // A read delta renders as a plain instruction.
        let read = ResolvedRequest {
            key: "read:src/lib.rs".into(),
            kind: ResolvedRequestKind::Read {
                path: "src/lib.rs".into(),
                start_line: 10,
                end_line: 42,
            },
            contributions: vec![],
        };
        assert_eq!(
            delta_gather_prompt(&read),
            "Gather only the evidence for this task and record every unit. Read src/lib.rs lines 10-42 and record it as a snippet."
        );
    }

#[test]
    fn member_payload_places_package_digest_and_round_instructions_in_user_text() {
        let prompt = member_consult_prompt("request", None, "PACKAGE", "DIGEST", 2, true);
        // Stable material first and the round instruction last, so a later round
        // appends to this prompt instead of rewriting its opening.
        assert!(prompt.starts_with("REQUEST\nrequest\n\nEVIDENCE PACKAGE\nPACKAGE"));
        assert!(
            prompt.find("CORRECTION DIGEST").unwrap() > prompt.find("EVIDENCE PACKAGE").unwrap()
        );
        assert!(prompt.contains("CORRECTION DIGEST\nDIGEST\n\nROUND 2 "));
        assert!(prompt.ends_with("This is the forced-final round: verdict_status must be final or abstain; the module stamps forced_final."));
        // The user prompt must NOT carry the static schema block: that lives in the
        // system prompt now.
        assert!(!prompt.contains("verdict_status:"));
        assert!(!prompt.contains("based_on:"));
        assert!(!prompt.contains("claims: array"));
    }

#[test]
    fn zoom_and_outline_replies_use_afts_real_wire_shape() {
        // AFT's actual ZoomResponse: {name, kind, range: {start_line: 1-based
        // snake_case, ...}, content, context_before/after, annotations}: no
        // `path` field anywhere (the path is implicit in the request), and no
        // top-level line fields. A collector that requires a `path` key rejects
        // every reply of this shape, starving panel members of the symbol
        // bodies they requested.
        let repo = evidence_fixture_repository(&["Cargo.toml"]);
        let root = repo.path();
        // Point the reply at wherever `[workspace]` sits today, so editing the
        // manifest's leading comments doesn't break a test about reply shapes.
        let workspace_line = std::fs::read_to_string(root.join("Cargo.toml"))
            .unwrap()
            .lines()
            .position(|line| line == "[workspace]")
            .expect("the workspace manifest has a [workspace] table")
            + 1;
        let zoom_reply = json!({
            "structuredContent": {
                "id": "z1",
                "success": true,
                "name": "workspace",
                "kind": "table",
                "range": { "start_line": workspace_line, "start_col": 1, "end_line": workspace_line + 10, "end_col": 1 },
                "content": "model-visible bytes (ignored; disk wins)",
                "context_before": [],
                "context_after": [],
                "annotations": { "calls_out": [ {"name": "noise", "line": 3} ], "called_by": [] },
                "text": "rendered text"
            }
        });
        let drafts = signature_drafts_from_reply(
            &root,
            "workspace",
            "Cargo.toml",
            "zoom",
            json!({"filePath":"Cargo.toml","symbols":"workspace"}),
            &zoom_reply,
        )
        .expect("real zoom shape converts");
        assert_eq!(drafts.len(), 1, "CallRef annotation noise is not collected");
        let value: Value = serde_json::from_str(&drafts[0].unit_json).unwrap();
        assert_eq!(
            value["path"], "Cargo.toml",
            "path falls back to the request"
        );
        assert_eq!(value["symbol"], "workspace");
        assert!(value["text"].as_str().unwrap().contains("[workspace]"));

        // AFT's actual OutlineEntry tree: nested `members` sit inside the
        // parent's range, so only the top-level entry converts.
        let outline_reply = json!({
            "structuredContent": {
                "id": "o1",
                "success": true,
                "entries": [{
                    "name": "workspace",
                    "kind": "table",
                    "range": { "start_line": 18, "start_col": 1, "end_line": 28, "end_col": 1 },
                    "exported": true,
                    "members": [{
                        "name": "inner",
                        "kind": "field",
                        "range": { "start_line": 19, "start_col": 1, "end_line": 19, "end_col": 9 },
                        "exported": false,
                        "members": []
                    }]
                }],
                "text": "tree text"
            }
        });
        let outline_drafts = signature_drafts_from_reply(
            &root,
            "workspace",
            "Cargo.toml",
            "outline",
            json!({"target":"Cargo.toml"}),
            &outline_reply,
        )
        .expect("real outline shape converts");
        assert_eq!(
            outline_drafts.len(),
            1,
            "members inside the parent range are not double-collected"
        );
    }

#[test]
    fn mutation_proof_absolute_in_repo_read_rebases_to_the_pinned_gather_root() {
        let caller_root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../..")
            .canonicalize()
            .expect("workspace root");
        let relative = Path::new("crates/prefrontal-core/src/consult/requests.rs");
        let original_path = caller_root.join(relative);
        let suffix = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos();
        let gather_root = prefrontal_test_support::scratch_root().join(format!(
            "alfonso-consult-path-rebase-{}-{suffix}",
            std::process::id()
        ));
        let pinned_path = gather_root.join(relative);
        std::fs::create_dir_all(pinned_path.parent().expect("pinned parent"))
            .expect("pinned parent directory");
        std::fs::write(&pinned_path, "pinned gather bytes\nsecond line\n").expect("pinned fixture");

        let kind = ResolvedRequestKind::Read {
            path: original_path.to_string_lossy().into_owned(),
            start_line: 1,
            end_line: 1,
        };
        let rebased = rebase_deterministic_request_kind(&kind, &caller_root, &gather_root)
            .expect("in-repository absolute path rebases");
        let ResolvedRequestKind::Read { path, .. } = rebased else {
            panic!("read kind changed")
        };
        assert_eq!(Path::new(&path), pinned_path);
        let (text, end_line) = read_snippet_from_root(&gather_root, &path, 1, 1, None)
            .expect("rebased path reads from the gather root");
        assert_eq!(text, "pinned gather bytes\n");
        assert_eq!(end_line, 1);

        std::fs::remove_dir_all(gather_root).expect("fixture cleanup");
    }

#[test]
    fn mutation_proof_tracked_room_sources_request_read_ledgers_and_git_fact() {
        let repo = evidence_fixture_repository(&[
            "crates/prefrontal-core-module/src/gather_evidence/fixtures/rooms-delivery-audit.md",
            "crates/prefrontal-core-module/src/gather_evidence/fixtures/rooms-lifecycle-audit.md",
            "crates/prefrontal-core/src/rooms/mod.rs",
        ]);
        let root = repo.path().canonicalize().expect("fixture repository");
        // Small tracked stand-ins for audit ledgers: the test needs readable
        // files at in-repository absolute paths, not their contents.
        let audit_paths = [
            "crates/prefrontal-core-module/src/gather_evidence/fixtures/rooms-delivery-audit.md",
            "crates/prefrontal-core-module/src/gather_evidence/fixtures/rooms-lifecycle-audit.md",
        ];

        for relative in audit_paths {
            let requested = root.join(relative).to_string_lossy().into_owned();
            let request = ResolvedRequestKind::Read {
                path: requested,
                start_line: 1,
                end_line: 2_000,
            };
            let ResolvedRequestKind::Read {
                path,
                start_line,
                end_line,
            } = rebase_deterministic_request_kind(&request, &root, &root)
                .expect("specimen ledger path rebases")
            else {
                panic!("read request changed kind")
            };
            let resolved = read_snippet_from_root_with_metadata(
                &root,
                &path,
                start_line,
                end_line,
                Some(snippet_token_ceiling(48_000, None) as u32),
            )
            .expect("specimen ledger request reads bytes");
            assert!(!resolved.text.is_empty(), "{relative}");
            assert!(resolved.total_lines > 0, "{relative}");
        }

        let rooms_path = root.join("crates/prefrontal-core/src/rooms");
        let head = git_head_for_directory(&root).expect("fixture repo HEAD resolves");
        let head = &head[..12];
        let request = EvidenceRequest {address: None,
            request_type: EvidenceRequestType::Git,
            target: format!("commit:{head}:{}", rooms_path.display()),
            scope: None,
            priority: RequestPriority::Blocking,
            expected_discriminant: None,
            max_tokens: None,
        };
        let RequestResolution::Git {
            fact,
            git_ref,
            path,
            hunks,
        } = request_resolution(&request)
        else {
            panic!("git request resolved to the wrong kind")
        };
        let request = ResolvedRequestKind::Git {
            fact,
            git_ref,
            path,
            hunks,
        };
        let ResolvedRequestKind::Git {
            fact,
            git_ref,
            path,
            ..
        } = rebase_deterministic_request_kind(&request, &root, &root)
            .expect("specimen git path rebases")
        else {
            panic!("git request changed kind")
        };
        let draft = git_fact_draft(&root, &fact, &git_ref, path.as_deref())
            .expect("specimen git request returns commit bytes");
        let value: Value = serde_json::from_str(&draft.unit_json).expect("git evidence JSON");
        assert_eq!(value["ref"], head);
        assert!(value["text"]
            .as_str()
            .is_some_and(|text| text.contains("commit")));
    }

    #[test]
    fn gather_search_request_rebase_preserves_filters_and_fields() {
        use prefrontal_test_support::test_absolute_path;

        let caller = Path::new(test_absolute_path!("/live/repository"));
        let gather = Path::new(test_absolute_path!("/frozen/evidence"));
        for (path_filter, expected_filter) in [
            (
                Some(test_absolute_path!("/live/repository/crates/daemon/src")),
                Some(test_absolute_path!("/frozen/evidence/crates/daemon/src")),
            ),
            (caller.to_str(), gather.to_str()),
            (None, None),
        ] {
            let request = ResolvedRequestKind::Search {
                lane: "lexical".into(),
                query: "SpawnAdmission".into(),
                path_filter: path_filter.map(str::to_string),
                offset: 7,
            };
            assert_eq!(
                rebase_deterministic_request_kind(&request, caller, gather).unwrap(),
                ResolvedRequestKind::Search {
                    lane: "lexical".into(),
                    query: "SpawnAdmission".into(),
                    path_filter: expected_filter
                        .map(|path| path.replace('/', std::path::MAIN_SEPARATOR_STR)),
                    offset: 7,
                },
            );
        }
    }

    #[test]
    fn gather_search_resolution_rebase_preserves_candidates_and_fields() {
        use prefrontal_test_support::test_absolute_path;

        let request = ResolvedRequestKind::NeedsSearchResolution {
            operation: EvidenceRequestType::FollowSymbol,
            symbol: "SpawnAdmission".into(),
            candidate_paths: vec![
                test_absolute_path!("/live/repository/crates/daemon/src/lib.rs").into(),
                "crates/daemon/src/worker.rs".into(),
            ],
        };
        assert_eq!(
            rebase_deterministic_request_kind(
                &request,
                Path::new(test_absolute_path!("/live/repository")),
                Path::new(test_absolute_path!("/frozen/evidence")),
            ).unwrap(),
            ResolvedRequestKind::NeedsSearchResolution {
                operation: EvidenceRequestType::FollowSymbol,
                symbol: "SpawnAdmission".into(),
                candidate_paths: vec![
                    test_absolute_path!("/frozen/evidence/crates/daemon/src/lib.rs")
                        .replace('/', std::path::MAIN_SEPARATOR_STR),
                    test_absolute_path!("/frozen/evidence/crates/daemon/src/worker.rs")
                        .replace('/', std::path::MAIN_SEPARATOR_STR),
                ],
            },
        );
    }

    #[test]
    fn gather_search_request_rebase_rejects_escapes() {
        let caller = Path::new("/live/repository");
        let gather = Path::new("/frozen/evidence");
        for path in [
            "/outside/repository/src",
            "/live/repository-other/src",
            "/live/repository/../outside/src",
            "crates/../../outside/src",
        ] {
            for request in [
                ResolvedRequestKind::Search {
                    lane: "semantic".into(),
                    query: "SpawnAdmission".into(),
                    path_filter: Some(path.into()),
                    offset: 0,
                },
                ResolvedRequestKind::NeedsSearchResolution {
                    operation: EvidenceRequestType::Zoom,
                    symbol: "SpawnAdmission".into(),
                    candidate_paths: vec!["crates/daemon/src/lib.rs".into(), path.into()],
                },
            ] {
                let error = rebase_deterministic_request_kind(&request, caller, gather).unwrap_err();
                assert!(matches!(error, AftDirectError::InvalidReply(ref message)
                    if message.contains("escapes the gather root")), "{path}: {error}");
            }
        }
    }

    #[test]
    fn deterministic_request_rebase_covers_every_path_bearing_arm() {
        use prefrontal_test_support::test_absolute_path;

        let caller = Path::new(test_absolute_path!("/caller/repository"));
        let gather = Path::new(test_absolute_path!("/pinned/worktree"));
        let original = test_absolute_path!("/caller/repository/src/lib.rs");
        let pinned = test_absolute_path!("/pinned/worktree/src/lib.rs")
            .replace('/', std::path::MAIN_SEPARATOR_STR);

        let symbol = ResolvedRequestKind::Symbol {
            operation: EvidenceRequestType::Zoom,
            symbol: "Thing".into(),
            path: original.into(),
        };
        assert!(matches!(
            rebase_deterministic_request_kind(&symbol, caller, gather).unwrap(),
            ResolvedRequestKind::Symbol { path, .. } if path == pinned
        ));

        let callgraph = ResolvedRequestKind::Callgraph {
            op: "callers".into(),
            symbol: format!("{original}#Thing"),
            depth: 1,
        };
        assert!(matches!(
            rebase_deterministic_request_kind(&callgraph, caller, gather).unwrap(),
            ResolvedRequestKind::Callgraph { symbol, .. }
                if symbol == format!("{pinned}#Thing")
        ));

        let git = ResolvedRequestKind::Git {
            fact: "diffstat".into(),
            git_ref: "HEAD".into(),
            path: Some(original.into()),
            hunks: None,
        };
        assert!(matches!(
            rebase_deterministic_request_kind(&git, caller, gather).unwrap(),
            ResolvedRequestKind::Git { path: Some(path), .. } if path == pinned
        ));
    }

#[test]
    fn mutation_proof_two_segment_git_path_shifts_to_head_and_executes() {
        let request = EvidenceRequest {address: None,
            request_type: EvidenceRequestType::Git,
            target: "commit:crates/prefrontal-core/src/consult/requests.rs".into(),
            scope: None,
            priority: RequestPriority::Blocking,
            expected_discriminant: None,
            max_tokens: None,
        };
        let RequestResolution::Git {
            fact,
            git_ref,
            path,
            ..
        } = request_resolution(&request)
        else {
            panic!("git request resolved to the wrong kind")
        };
        assert_eq!(fact, "commit");
        assert_eq!(git_ref, "HEAD");
        assert_eq!(
            path.as_deref(),
            Some("crates/prefrontal-core/src/consult/requests.rs")
        );

        let repo = evidence_fixture_repository(&["crates/prefrontal-core/src/consult/requests.rs"]);
        let root = repo.path();
        let draft = git_fact_draft(&root, &fact, &git_ref, path.as_deref())
            .expect("commit:<path> executes against HEAD with a pathspec");
        let value: Value = serde_json::from_str(&draft.unit_json).expect("git evidence JSON");
        assert_eq!(value["ref"], "HEAD");
        assert_eq!(
            value["path"],
            "crates/prefrontal-core/src/consult/requests.rs"
        );

        for (target, expected_ref, expected_path) in [
            (
                "diffstat:crates/prefrontal-core/src/consult/requests.rs",
                "HEAD",
                Some("crates/prefrontal-core/src/consult/requests.rs"),
            ),
            (
                "commit:HEAD:crates/prefrontal-core/src/consult/requests.rs",
                "HEAD",
                Some("crates/prefrontal-core/src/consult/requests.rs"),
            ),
            ("commit:feature/gather-rig", "feature/gather-rig", None),
        ] {
            let request = EvidenceRequest {
                target: target.into(),
                ..request.clone()
            };
            let RequestResolution::Git { git_ref, path, .. } = request_resolution(&request) else {
                panic!("git request resolved to the wrong kind")
            };
            assert_eq!(git_ref, expected_ref, "{target}");
            assert_eq!(path.as_deref(), expected_path, "{target}");
        }
    }

#[test]
    fn read_outline_and_git_conversions_use_module_owned_bytes() {
        let repo = evidence_fixture_repository(&["Cargo.toml"]);
        let root = repo.path();
        let (text, _) = read_snippet_from_root(&root, "Cargo.toml", 18, 28, None).unwrap();
        let read = evidence_draft(
            &root,
            EvidencePayload::Snippet(SnippetEvidence {
                path: "Cargo.toml".to_string(),
                lang: String::new(),
                start_line: 18,
                end_line: 28,
                content_sha256: String::new(),
                text,
                file_total_lines: 0,
                complete: Some(false),
                truncated: false,
                omitted_line_ranges: Vec::new(),
                source_sha256: None,
            }),
            "read",
            json!({"filePath":"Cargo.toml","startLine":18,"endLine":28}),
        )
        .unwrap();
        let read_value: Value = serde_json::from_str(&read.unit_json).unwrap();
        assert_eq!(read_value["kind"], "snippet");
        assert!(read_value["contentSha256"]
            .as_str()
            .is_some_and(|sha| sha.len() == 64));

        let outline = json!({"structuredContent": {"symbols": [{
            "path": "Cargo.toml",
            "symbol": "workspace",
            "kind": "table",
            "startLine": 18,
            "endLine": 28
        }]}});
        let outline_drafts = signature_drafts_from_reply(
            &root,
            "workspace",
            "Cargo.toml",
            "outline",
            json!({"target":"Cargo.toml"}),
            &outline,
        )
        .unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&outline_drafts[0].unit_json).unwrap()["source"]["tool"],
            "outline"
        );

        let git = git_fact_draft(&root, "commit", "HEAD", None).unwrap();
        let git_value: Value = serde_json::from_str(&git.unit_json).unwrap();
        assert_eq!(git_value["kind"], "git_fact");
        assert!(git_value["text"]
            .as_str()
            .is_some_and(|text| text.contains("commit")));
    }

#[test]
    fn callgraph_conversion_requires_structured_relations() {
        let repo = evidence_fixture_repository(&[]);
        let root = repo.path();
        let arguments = json!({
            "op": "callers",
            "filePath": "crates/prefrontal-core/src/consult/requests.rs",
            "symbol": "decide_round",
            "depth": 1
        });
        let malformed = json!({"structuredContent": {"text": "not relations"}});
        assert!(
            relation_drafts_from_reply(&root, "callgraph", arguments.clone(), &malformed,).is_err()
        );
        let reply = json!({"structuredContent": {"relations": [{
            "from": {"symbol":"drive", "path":"driver.rs", "line":10},
            "edge":"calls",
            "to": {"symbol":"decide_round", "path":"requests.rs", "line":707}
        }]}});
        let drafts = relation_drafts_from_reply(&root, "callgraph", arguments, &reply).unwrap();
        let value: Value = serde_json::from_str(&drafts[0].unit_json).unwrap();
        assert_eq!(value["kind"], "relation");
        assert_eq!(value["from"]["symbol"], "drive");
        assert_eq!(value["to"]["symbol"], "decide_round");
    }

#[test]
    fn dirty_tree_refuses_an_audit_fire_listing_entries_while_cortexkit_only_dirt_passes() {
        let rt = runtime();
        let repo = rt.core_ctx.project_root.join("audit-fire-repo");
        init_git_repo(&repo);
        let cortexkit = repo.join(".cortexkit/prefrontal/drafts/audit.md");
        std::fs::create_dir_all(cortexkit.parent().unwrap()).unwrap();
        std::fs::write(&cortexkit, "audit draft\n").unwrap();
        rt.campaign.require_clean_evidence_fire(&repo.to_string_lossy(), &[], false)
            .expect("module-owned draft dirt must remain exempt");

        std::fs::write(repo.join("scratch.rs"), "owner edit\n").unwrap();
        let refusal = rt
            .campaign.require_clean_evidence_fire(&repo.to_string_lossy(), &[], false)
            .unwrap_err();
        assert_eq!(refusal.code, "parent_dirty");
        assert!(refusal.message.contains("scratch.rs"));
        assert!(!refusal.message.contains("audit.md"));
        assert!(refusal
            .message
            .contains("Commit or stash them, add covered files to `evidence.include`, then retry."));
    }

#[tokio::test]
    async fn gather_reads_resolve_from_the_pinned_worktree_path_not_the_repo_root() {
        let rt = runtime();
        let head = init_git_repo(&rt.core_ctx.project_root);
        let consult = create_runtime_consult(&rt, "ct-pinned-gather-root", &[]);
        rt.store
            .pin_evidence_head_sha(&consult.consult_id, &head, now_ms())
            .unwrap();
        let worktree_root = rt.core_ctx.project_root.join("gather-worktrees");
        {
            let mut config = rt.core_ctx.worktrees.lock().unwrap();
            config.root = Some(worktree_root.to_string_lossy().into_owned());
            config.hydrate_enabled = false;
        }
        std::fs::write(rt.core_ctx.project_root.join("README.md"), "live owner edit\n").unwrap();
        let pinned = rt.campaign.evidence_read_root(rt.campaign_ports(), &consult).await.unwrap();
        assert_ne!(pinned, rt.core_ctx.project_root);
        assert_eq!(
            std::fs::read_to_string(pinned.join("README.md")).unwrap(),
            "test\n"
        );
        assert_eq!(git_head_for_directory(&pinned).unwrap(), head);
        rt.campaign.reclaim_consult_evidence_worktree(&consult).await;
    }
    };
}

pub(crate) use gather_evidence_manager_athena_v2_driver_tests_items;

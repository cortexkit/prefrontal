use super::*;

#[test]
fn rearm_cancelled_slice_preserves_work_before_async_reclaim() {
    for (committed, dirty, earlier_ref) in [
        (true, true, false),
        (true, true, true),
        (true, false, false),
        (false, true, false),
        (false, false, false),
    ] {
        let store = fresh_store("rearm-cancel-before-reclaim.db");
        let campaign = "ct_rearm_cancel_before_reclaim";
        prefrontal_core_store::work_graph_fixtures::spec_test::SeedSpecCampaign::seed_spec_campaign(store.as_ref(), &campaign_input(campaign), now_ms())
            .unwrap();
        let minted = mint_two_slice_campaign(&store, campaign);
        let slice = minted
            .item_ids
            .iter()
            .find(|id| id.ends_with(":s1"))
            .unwrap();
        let scratch = prefrontal_test_support::ScratchDir::new("rearm-cancel-before-reclaim");
        let repo = scratch.path().join("repo");
        std::fs::create_dir_all(&repo).unwrap();
        let git = |directory: &std::path::Path, args: &[&str]| {
            let output = std::process::Command::new("git")
                .arg("-C")
                .arg(directory)
                .args(args)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "git {args:?}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            String::from_utf8_lossy(&output.stdout).trim().to_string()
        };
        assert!(
            !repo.join(".git").exists(),
            "fixture must not reuse a Git repository"
        );
        git(&repo, &["init"]);
        // The clean arm must agree with Core's Git, which ignores system config.
        git(&repo, &["config", "--local", "core.autocrlf", "false"]);
        git(&repo, &["config", "user.name", "Test"]);
        git(&repo, &["config", "user.email", "test@example.test"]);
        std::fs::write(repo.join("base.txt"), "base\n").unwrap();
        git(&repo, &["add", "."]);
        git(&repo, &["commit", "-m", "base"]);
        let task_id = "bg_cancel_before_reclaim";
        let cfg = prefrontal_core_module::worktree::WorktreesConfig {
            root: Some(
                scratch
                    .path()
                    .join("worker-trees")
                    .to_string_lossy()
                    .into_owned(),
            ),
            hydrate_enabled: false,
            ..Default::default()
        };
        let mut planned = prefrontal_core_module::worktree::plan_task_worktree(
            &cfg,
            task_id,
            "cancelled slice",
            repo.to_str().unwrap(),
        )
        .unwrap()
        .unwrap();
        planned.branch = format!("alfonso/task/{task_id}-v2");
        let worktree =
            prefrontal_core_module::worktree::materialize_task_worktree(&cfg, planned).unwrap();
        let checkout = std::path::Path::new(&worktree.path);
        if committed {
            std::fs::write(checkout.join("committed.txt"), "committed work\n").unwrap();
            git(checkout, &["add", "."]);
            git(checkout, &["commit", "-m", "worker commit"]);
        }
        let reference = prefrontal_core_module::worktree::reclaimed_delivery_ref(task_id);
        if earlier_ref {
            prefrontal_core_module::worktree::preserve_reclaimed_delivery(
                &worktree.repo_root,
                task_id,
                &git(checkout, &["rev-parse", "HEAD"]),
            )
            .unwrap();
        }
        if dirty {
            std::fs::write(checkout.join("base.txt"), "uncommitted tracked work\n").unwrap();
            std::fs::write(checkout.join("dirty.txt"), "uncommitted new work\n").unwrap();
        }
        store
            .record_task(
                &RecordTaskInput {
                    background_task_id: task_id.into(),
                    task_state: Some("cancelled".into()),
                    status_snapshot: "cancelled".into(),
                    worktree_json: Some(serde_json::to_string(&worktree).unwrap()),
                    ..Default::default()
                },
                now_ms(),
            )
            .unwrap();
        store.link_execution(slice, task_id).unwrap();
        store.cancel_campaign_item(slice).unwrap();
        let params =
            json!({"id":slice,"idempotencyKey":"cancel-before-reclaim","callerSessionID":"parent"});
        let reply = dispatch("rearm_slice", params.clone(), &store).unwrap();
        assert!(reply["continueBgTaskId"].is_null(), "{reply}");
        if committed || dirty {
            assert_eq!(reply["savedWorkRefs"], json!([reference]), "{reply}");
            let tip = git(
                &repo,
                &[
                    "rev-parse",
                    "--verify",
                    reply["savedWorkRefs"][0].as_str().unwrap(),
                ],
            );
            assert_ne!(tip, worktree.base_sha);
            if committed {
                assert_eq!(
                    git(&repo, &["show", &format!("{tip}:committed.txt")]),
                    "committed work"
                );
            }
            if dirty {
                assert_eq!(
                    git(&repo, &["show", &format!("{tip}:base.txt")]),
                    "uncommitted tracked work"
                );
                assert_eq!(
                    git(&repo, &["show", &format!("{tip}:dirty.txt")]),
                    "uncommitted new work"
                );
            }
            git(&repo, &["worktree", "remove", "--force", &worktree.path]);
            git(&repo, &["branch", "-D", &worktree.branch]);
            assert_eq!(git(&repo, &["rev-parse", "--verify", &reference]), tip);
        } else {
            assert_eq!(reply["savedWorkRefs"], json!([]));
        }
        assert_eq!(dispatch("rearm_slice", params, &store).unwrap(), reply);
    }
}

#[test]
fn rearm_slice_without_a_worktree_reports_fresh() {
    let (store, path) = fresh_store_with_path("work-rearm-unlaunched.db");
    let campaign = "ct_00000000-0000-4000-8000-000000000102";
    prefrontal_core_store::work_graph_fixtures::spec_test::SeedSpecCampaign::seed_spec_campaign(
        store.as_ref(),
        &campaign_input(campaign),
        now_ms(),
    )
    .unwrap();
    let minted = mint_graph_fixture(
        &store,
        &prefrontal_core::work_graph::types::MintGraphInput {
            campaign_id: campaign.into(),
            revision: 1,
            rigor: prefrontal_core::work_graph::types::RigorLevel::R1,
            epic_title: "Unlaunched retry".into(),
            spec_document_ref: "draft.md".into(),
            slices: vec![prefrontal_core::work_graph::types::MintSliceInput {
                title: "Slice".into(),
                acceptance_criteria: vec!["ready".into()],
                dependencies: vec![],
                file_fence: vec![],
                description: None,
            }],
        },
    );
    let conn = rusqlite::Connection::open(&path).unwrap();
    conn.execute(
        "UPDATE campaign SET phase='dispatch',spec_rounds_used=1 WHERE campaign_id=?1",
        [campaign],
    )
    .unwrap();
    conn.execute(
        "UPDATE consult SET consult_kind='spec',phase='dispatch' WHERE consult_id=?1",
        [campaign],
    )
    .unwrap();
    drop(conn);
    let slice = minted
        .item_ids
        .iter()
        .find(|id| id.ends_with(":s1"))
        .unwrap();
    let attempt = store
        .claim_dispatch(&prefrontal_core::work_graph::types::ClaimDispatchInput {
            item_id: slice.clone(),
            revision: 1,
            launch_payload_json: "{}".into(),
        })
        .unwrap();
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: attempt.bg_task_id.clone(),
                task_state: Some("error".into()),
                status_snapshot: "error".into(),
                ..Default::default()
            },
            now_ms(),
        )
        .unwrap();
    store.link_execution(slice, &attempt.bg_task_id).unwrap();
    store.mark_dispatch_launched(&attempt.intent_id).unwrap();
    store
        .reconcile_dispatch_failure(
            &attempt.intent_id,
            &attempt.bg_task_id,
            "worker never launched",
        )
        .unwrap();
    for _ in 0..2 {
        let reply = dispatch(
            "rearm_slice",
            json!({"id":slice,"idempotencyKey":"empty-rearm","callerSessionID":"parent"}),
            &store,
        )
        .unwrap();
        assert!(reply["continueBgTaskId"].is_null(), "{reply}");
        assert_eq!(reply["savedWorkRefs"], json!([]));
    }
}

#[test]
fn rearm_slice_requires_saved_work_before_recording_a_continuation() {
    use prefrontal_core::manager::store::ManagerTaskStore;
    let store = fresh_store("rearm-continuation-replay.db");
    let campaign = "ct_rearm_continuation_replay";
    prefrontal_core_store::work_graph_fixtures::spec_test::SeedSpecCampaign::seed_spec_campaign(
        store.as_ref(),
        &campaign_input(campaign),
        now_ms(),
    )
    .unwrap();
    let minted = mint_two_slice_campaign(&store, campaign);
    let slice = minted
        .item_ids
        .iter()
        .find(|id| id.ends_with(":s1"))
        .unwrap();
    let other = minted
        .item_ids
        .iter()
        .find(|id| id.ends_with(":s2"))
        .unwrap();
    let checkout = temp_path("rearm-saved-checkout");
    std::fs::create_dir_all(&checkout).unwrap();
    let git = |args: &[&str]| {
        let output = std::process::Command::new("git")
            .arg("-C")
            .arg(&checkout)
            .args(["-c", "user.name=Test", "-c", "user.email=test@example.test"])
            .args(args)
            .output()
            .unwrap();
        assert!(output.status.success(), "git {args:?}: {:?}", output);
        String::from_utf8(output.stdout).unwrap().trim().to_owned()
    };
    git(&["init", "-b", "attempt"]);
    git(&["commit", "--allow-empty", "-m", "dispatch base"]);
    let base = git(&["rev-parse", "HEAD"]);
    store
        .record_task(
            &prefrontal_core::manager::RecordTaskInput {
                background_task_id: "bg_rearm_saved".into(),
                worktree_json: Some(
                    json!({"path":checkout,"repoRoot":checkout,"branch":"attempt","baseSha":base})
                        .to_string(),
                ),
                ..Default::default()
            },
            now_ms(),
        )
        .unwrap();
    store.link_execution(slice, "bg_rearm_saved").unwrap();
    store.cancel_campaign_item(slice).unwrap();
    let params = json!({"id":slice,"idempotencyKey":"receipt-first","callerSessionID":"parent","continueFrom":"bg_rearm_saved","prompt":"Keep the saved work."});
    let before = store.get_item(slice).unwrap();
    let error = dispatch("rearm_slice", params.clone(), &store).unwrap_err();
    assert_eq!(error.code, "continue_from_refused");
    assert!(error.message.contains("Retry with only id and prompt"));
    assert_eq!(store.get_item(slice).unwrap(), before);
    assert!(store.rearm_receipt_item("receipt-first").unwrap().is_none());

    std::fs::write(checkout.join("saved.txt"), "saved work\n").unwrap();
    git(&["add", "saved.txt"]);
    git(&["commit", "-m", "saved work"]);
    let first = dispatch("rearm_slice", params.clone(), &store).unwrap();
    assert_eq!(first["continueBgTaskId"], "bg_rearm_saved");
    assert_eq!(
        store
            .rearm_receipt_item("receipt-first")
            .unwrap()
            .as_deref(),
        Some(slice.as_str())
    );
    let recorded = store
        .rearm_continuation(slice, first["rearmAt"].as_i64().unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(recorded.continue_from.as_deref(), Some("bg_rearm_saved"));
    assert_eq!(recorded.addendum.as_deref(), Some("Keep the saved work."));
    std::fs::remove_dir_all(&checkout).unwrap();
    assert_eq!(
        dispatch("rearm_slice", params.clone(), &store).unwrap(),
        first
    );
    let mut changed = params.clone();
    changed["continueFrom"] = json!(42);
    changed["base"] = json!("HEAD");
    changed["prompt"] = json!("ignored on replay");
    assert_eq!(dispatch("rearm_slice", changed, &store).unwrap(), first);
    let mut non_owner = params.clone();
    non_owner["callerSessionID"] = json!("another-owner");
    let error = dispatch("rearm_slice", non_owner, &store).unwrap_err();
    assert_eq!(error.code, "rearm_slice_not_owner");
    assert_eq!(error.message, "Only the campaign owner can re-arm a slice; ask that owner to run work(action=\"run\", id=<slice>), optionally with prompt or continue_from.");
    let mut other_item = params.clone();
    other_item["id"] = json!(other);
    assert_eq!(dispatch("rearm_slice", other_item, &store).unwrap_err().message, "Campaign slice retry refused: the internal idempotency key was already used for another item");
    store.cancel_campaign_item(&minted.epic_id).unwrap();
    assert_eq!(
        dispatch("rearm_slice", params, &store).unwrap_err().code,
        "rearm_slice_campaign_closed"
    );
}

#[test]
fn rearm_slice_validates_continuation_before_mutation_and_ignores_blank_prompt() {
    let store = fresh_store("rearm-continuation-validation.db");
    let campaign = "ct_rearm_continuation_validation";
    prefrontal_core_store::work_graph_fixtures::spec_test::SeedSpecCampaign::seed_spec_campaign(
        store.as_ref(),
        &campaign_input(campaign),
        now_ms(),
    )
    .unwrap();
    let minted = mint_two_slice_campaign(&store, campaign);
    let slice = minted
        .item_ids
        .iter()
        .find(|id| id.ends_with(":s1"))
        .unwrap();
    store.cancel_campaign_item(slice).unwrap();
    for value in [json!(42), Value::Null, json!(""), json!("bg_wrong_item")] {
        let rendered = value
            .as_str()
            .filter(|id| !id.trim().is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| value.to_string());
        let mut params = json!({"id":slice,"idempotencyKey":"validation","continueFrom":value});
        let error = dispatch("rearm_slice", params.clone(), &store).unwrap_err();
        assert_eq!(error.code, "continue_from_refused");
        assert_eq!(
            error.message,
            format!("continue_from refused: {rendered} is not an execution of {slice}.")
        );
        params["base"] = Value::Null;
        let error = dispatch("rearm_slice", params, &store).unwrap_err();
        assert_eq!(error.code, "continue_from_refused");
        assert_eq!(
            error.message,
            prefrontal_core_module::continue_from::BASE_REFUSAL
        );
        assert!(store.rearm_receipt_item("validation").unwrap().is_none());
        assert_eq!(
            store.get_item(slice).unwrap().unwrap().status,
            prefrontal_core::work_graph::types::WorkItemStatus::Cancelled
        );
    }
    let reply = dispatch("rearm_slice", json!({"id":slice,"idempotencyKey":"blank-prompt","callerSessionID":"parent","prompt":"  \n "}), &store).unwrap();
    assert!(store
        .rearm_continuation(slice, reply["rearmAt"].as_i64().unwrap())
        .unwrap()
        .is_none());
}

#[test]
fn rearm_slice_preserves_typed_refusal_detail() {
    let store = fresh_store("work-rearm.db");
    let campaign_id = "ct_00000000-0000-4000-8000-000000000101";
    prefrontal_core_store::work_graph_fixtures::spec_test::SeedSpecCampaign::seed_spec_campaign(
        store.as_ref(),
        &campaign_input(campaign_id),
        now_ms(),
    )
    .unwrap();
    let minted = mint_graph_fixture(
        &store,
        &prefrontal_core::work_graph::types::MintGraphInput {
            campaign_id: campaign_id.into(),
            revision: 1,
            rigor: prefrontal_core::work_graph::types::RigorLevel::R1,
            epic_title: "Rearm contract".into(),
            spec_document_ref: "draft.md".into(),
            slices: vec![prefrontal_core::work_graph::types::MintSliceInput {
                title: "Slice".into(),
                acceptance_criteria: vec!["ready".into()],
                dependencies: vec![],
                file_fence: vec![],
                description: None,
            }],
        },
    );
    let slice = minted
        .item_ids
        .iter()
        .find(|id| id.ends_with(":s1"))
        .unwrap();
    // Before cancellation the slice is open: the refusal names the state
    // and the rule in prose, not the store's internal tag (a caller read
    // "storage backend: Invalid parameter name: rearm_slice_refused:..."
    // as a database failure).
    let open = dispatch(
        "rearm_slice",
        json!({ "id": slice, "idempotencyKey": "module-rearm-open", "callerSessionID": "parent" }),
        &store,
    )
    .unwrap_err();
    assert_eq!(open.code, "rearm_slice_refused");
    assert!(
        open.message.contains("the slice is open; rearm requires an owner-cancelled, strike-cancelled, infrastructure-failed or failed-execution slice"),
        "{}",
        open.message
    );
    assert!(open.message.ends_with(slice));
    assert!(
        !open.message.contains("Invalid parameter name"),
        "{}",
        open.message
    );
    store.cancel_campaign_item(slice).unwrap();

    let error = dispatch(
        "rearm_slice",
        json!({ "id": slice, "idempotencyKey": "module-rearm" }),
        &store,
    )
    .unwrap_err();
    assert_eq!(error.code, "rearm_slice_not_owner");
    assert!(error.message.contains("Only the campaign owner"));
    assert!(error.message.contains("ask that owner"));
    assert!(
        !error.message.contains("Invalid parameter name"),
        "{}",
        error.message
    );
    let rearmed = dispatch(
        "rearm_slice",
        json!({"id": slice, "idempotencyKey": "module-rearm", "callerSessionID": "parent"}),
        &store,
    )
    .unwrap();
    assert_eq!(rearmed["restoredItemIds"], json!([slice]));
    assert_eq!(rearmed["savedWorkRefs"], json!([]));
    assert!(rearmed["continueBgTaskId"].is_null());
    store.cancel_campaign_item(&minted.epic_id).unwrap();
    let closed = dispatch(
        "rearm_slice",
        json!({"id": slice, "idempotencyKey": "closed-rearm", "callerSessionID": "parent"}),
        &store,
    )
    .unwrap_err();
    assert_eq!(closed.code, "rearm_slice_campaign_closed");
    assert!(closed.message.contains("is closed"));
    assert!(
        closed.message.contains("start a new campaign from a corrected draft with work(action=\"spec\", draft=\"<path>\"): a closed campaign can't be refired."),
        "{}",
        closed.message
    );
}

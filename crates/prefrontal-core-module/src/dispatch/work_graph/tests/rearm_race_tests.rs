use super::*;

#[test]
fn slice_rearm_refuses_before_mutating_while_reclaim_holds_the_checkout() {
    slice_rearm_preservation_case("reclaiming");
}

#[test]
fn slice_rearm_preservation_refusal_leaves_the_graph_unchanged() {
    slice_rearm_preservation_case("detached");
}

#[test]
fn slice_rearm_committed_receipt_does_not_refuse_when_preservation_is_unavailable() {
    slice_rearm_preservation_case("receipt");
}

fn slice_rearm_preservation_case(mode: &str) {
    use prefrontal_base::worktree;
    use prefrontal_base::worktree_runtime::service_items::{
        claim_named_worktree_op_slot, leftovers_output_dir,
    };
    use prefrontal_core::work_graph::types::ClaimDispatchInput;
    use prefrontal_core_store::work_graph_fixtures::spec_test::SeedSpecCampaign;

    let (store, db) = fresh_store_with_path("rearm-race.db");
    let campaign = "ct_rearm_race";
    store
        .seed_spec_campaign(&campaign_input(campaign), now_ms())
        .unwrap();
    let minted = mint_two_slice_campaign(&store, campaign);
    let slice = minted
        .item_ids
        .iter()
        .find(|id| id.ends_with(":s1"))
        .unwrap();
    let dependent = minted
        .item_ids
        .iter()
        .find(|id| id.ends_with(":s2"))
        .unwrap();
    let conn = rusqlite::Connection::open(db).unwrap();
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
    let attempt = store
        .claim_dispatch(&ClaimDispatchInput {
            item_id: slice.clone(),
            revision: 1,
            launch_payload_json: "{}".into(),
        })
        .unwrap();
    let task_id = &attempt.bg_task_id;

    let scratch = prefrontal_test_support::ScratchDir::new("rearm-race-repository");
    let repo = scratch.path();
    let trees = prefrontal_test_support::ScratchDir::new("rearm-race-worker-trees");
    let git = |dir: &Path, args: &[&str]| {
        let output = std::process::Command::new("git")
            .arg("-C")
            .arg(dir)
            .args(["-c", "user.name=Test", "-c", "user.email=test@example.test"])
            .args(args)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap().trim().to_owned()
    };
    git(repo, &["init"]);
    git(repo, &["config", "user.name", "Test"]);
    git(repo, &["config", "user.email", "test@example.test"]);
    std::fs::write(repo.join("base.txt"), "base\n").unwrap();
    git(repo, &["add", "base.txt"]);
    git(repo, &["commit", "-m", "base"]);
    let cfg = worktree::WorktreesConfig {
        root: Some(trees.path().to_string_lossy().into_owned()),
        hydrate_enabled: false,
        ..Default::default()
    };
    let wt = worktree::create_task_worktree(&cfg, task_id, "rearm race", repo.to_str().unwrap())
        .unwrap()
        .unwrap();
    let tree = Path::new(&wt.path);
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: task_id.clone(),
                task_state: Some("cancelled".into()),
                status_snapshot: "cancelled".into(),
                worktree_json: Some(serde_json::to_string(&wt).unwrap()),
                ..Default::default()
            },
            now_ms(),
        )
        .unwrap();
    store.link_execution(slice, task_id).unwrap();
    store.mark_dispatch_launched(&attempt.intent_id).unwrap();
    assert_eq!(
        store.cancel_campaign_item(slice).unwrap(),
        vec![slice.clone(), dependent.clone()]
    );

    let key = "rearm-with-prior-checkout";
    let receipt = (mode == "receipt").then(|| {
        store
            .rearm_slice(&RearmSliceInput {
                item_id: slice.clone(),
                idempotency_key: key.to_owned(),
                caller_session_id: Some("parent".into()),
            })
            .unwrap()
    });
    let ops = Default::default();
    let hold_removal = (mode == "reclaiming")
        .then(|| claim_named_worktree_op_slot(&ops, task_id, "worktree removal").unwrap());
    let mut preserved = None;
    if hold_removal.is_some() {
        std::fs::write(tree.join("base.txt"), "saved\n").unwrap();
        let task = store.get_task(task_id).unwrap().unwrap();
        let patch = worktree::save_worktree_leftovers_patch(
            &wt,
            &leftovers_output_dir(Some(&task), &wt),
            task_id,
        )
        .unwrap();
        let tip = worktree::preserve_cancelled_worktree(
            &wt,
            task_id,
            &worktree::RetryPreservationControl::new(),
        )
        .unwrap()
        .tip;
        worktree::preserve_reclaimed_delivery(&wt.repo_root, task_id, &tip).unwrap();
        preserved = Some((patch, tip));
        // Stop removal after a tracked file is gone but while Git can still see the checkout.
        std::fs::remove_file(tree.join("base.txt")).unwrap();
    } else {
        git(tree, &["checkout", "--detach"]);
        std::fs::write(tree.join("base.txt"), "detached edit\n").unwrap();
    }

    let graph = || [slice, dependent].map(|id| store.get_item(id).unwrap().unwrap());
    let before = graph();
    let live_attempts = store.list_dispatch_attempts(slice, 1).unwrap().len();
    let params = json!({"id":slice,"callerSessionID":"parent","idempotencyKey":key,"prompt":"Retry addendum","model":"test/model"});
    let run = || rearm::rearm_slice(params.clone(), &store, None, &ops);
    let reply = run();
    if let Some(receipt) = receipt {
        let reply = reply.expect("a committed re-arm must not be reported as refused");
        assert_eq!(reply["operationId"], receipt.operation_id);
        assert_eq!(graph(), before);
    } else {
        assert_eq!(
            graph(),
            before,
            "a refused re-arm must not restore either slice"
        );
        assert!(store.rearm_receipt_item(key).unwrap().is_none());
        assert_eq!(
            store.list_dispatch_attempts(slice, 1).unwrap().len(),
            live_attempts
        );
        let error = reply.unwrap_err();
        if let Some((patch, tip)) = preserved {
            assert_eq!(error.code, "worktree_busy");
            assert!(error.message.contains(patch.to_str().unwrap()));
            assert_eq!(git(tree, &["rev-parse", "HEAD"]), tip);
            git(repo, &["worktree", "remove", "--force", &wt.path]);
            git(repo, &["branch", "-D", &wt.branch]);
            drop(hold_removal);
            let rearmed = run().unwrap();
            assert!(rearmed["continueBgTaskId"].is_null(), "{rearmed}");
            assert_eq!(
                rearmed["savedWorkRefs"],
                json!([worktree::reclaimed_delivery_ref(task_id)])
            );
            assert_eq!(rearmed["savedLeftoversPatches"], json!([patch]));
        } else {
            assert!(
                error.message.contains("symbolic-ref --short HEAD"),
                "{}",
                error.message
            );
        }
    }
}

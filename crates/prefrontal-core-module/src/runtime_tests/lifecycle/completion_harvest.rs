use std::path::Path;
use std::time::Duration;

use prefrontal_base::task_lifecycle::work_prompt_items::CompletionFreshness;
use prefrontal_core::manager::task_record::{
    ManagerTaskRecord, RecordTaskInput, SnapshotTaskResultInput,
};
use prefrontal_core::manager::ManagerTaskStore;
use prefrontal_test_support::{write_fake_tool, ScratchDir};
use serde_json::json;

use crate::clock::now_ms;
use crate::manager_runtime::{tests::runtime, ManagerRuntime};

const DECLARATION: &str = r#"<alfonso_background_result>{"commit_sha":"present","changed_files":["known.txt"]}</alfonso_background_result>"#;
const CASE_ENV: &str = "CK_TEST_COMPLETION_HARVEST";
const FAKE_GIT: &str = r#"#!/bin/sh
fixture=${0%/*}
case "$*" in
  *"status --porcelain --untracked-files=all")
    echo status >> "$fixture/calls"
    for i in $(seq 1 200); do
      if [ -e "$fixture/release" ]; then
        printf '?? known.txt\n?? stray.txt\n'
        exit 0
      fi
      sleep 0.02
    done
    touch "$fixture/forced-exit"
    exit 1 ;;
  *) PATH="${PATH#*:}" exec git "$@" ;;
esac
"#;

async fn completing_task(rt: &ManagerRuntime, id: &str, path: &Path) -> ManagerTaskRecord {
    rt.store
        .record_task(
            &RecordTaskInput {
                background_task_id: id.into(),
                agent: Some("explore".into()),
                status_snapshot: "running".into(),
                task_state: Some("running".into()),
                owner_provider_id: Some("prov".into()),
                worktree_json: Some(
                    json!({"path":path,"repoRoot":path,"branch":"worker","baseSha":""}).to_string(),
                ),
                ..Default::default()
            },
            1_000,
        )
        .unwrap();
    rt.store.set_task_session(id, id, 1, 1_100).unwrap();
    let task = rt.store.get_task(id).unwrap().unwrap();
    assert!(
        rt.work
            .claim_completion(
                rt.work_context().ports,
                &task,
                i64::MAX,
                CompletionFreshness::ConfirmedGone,
            )
            .await
    );
    rt.store.get_task(id).unwrap().unwrap()
}

async fn finalize(rt: &ManagerRuntime, task: &ManagerTaskRecord, text: &str) {
    assert!(rt
        .work
        .finalize_completed_task_with_source(
            rt.work_context().ports,
            task,
            task.session_id.as_deref().unwrap(),
            Some(text.into()),
        )
        .await
        .unwrap());
}

fn saved_text(rt: &ManagerRuntime, task: &ManagerTaskRecord) -> String {
    rt.store
        .get_result(&task.background_task_id)
        .unwrap()
        .unwrap()
        .result_text
        .unwrap()
}

#[tokio::test(flavor = "current_thread")]
async fn completion_harvest_skips_unwritable_results_and_does_not_block_tokio() {
    let Some(root) = std::env::var_os(CASE_ENV).map(std::path::PathBuf::from) else {
        // A child gets its own Git executable without changing PATH in parallel tests.
        let scratch = ScratchDir::new("completion-harvest");
        let root = scratch.path().canonicalize().unwrap();
        write_fake_tool(&root, "git", FAKE_GIT).unwrap();
        let path = std::env::var_os("PATH").unwrap();
        let fake_path =
            std::env::join_paths(std::iter::once(root.clone()).chain(std::env::split_paths(&path)))
                .unwrap();
        let output =
            std::process::Command::new(prefrontal_test_support::current_test_exe().unwrap())
                .args([
                    "--exact",
                    std::thread::current().name().unwrap(),
                    "--nocapture",
                ])
                .env(CASE_ENV, root)
                .env("PATH", fake_path)
                .output()
                .unwrap();
        assert!(output.status.success(), "{output:?}");
        assert!(
            String::from_utf8_lossy(&output.stdout).contains("1 passed"),
            "{output:?}"
        );
        return;
    };

    let checkout = root.join("checkout");
    std::fs::create_dir(&checkout).unwrap();
    let rt = runtime();
    let malformed_tail =
        format!("{DECLARATION}\n<alfonso_background_result>{{bad}}</alfonso_background_result>");
    let calls = || {
        prefrontal_base::worktree::git_command_count_for_test(checkout.to_str().unwrap(), "status")
    };
    for (id, text) in [
        ("bg_plain", "plain completion"),
        (
            "bg_bad_json",
            "<alfonso_background_result>{bad}</alfonso_background_result>",
        ),
        (
            "bg_array",
            "<alfonso_background_result>[]</alfonso_background_result>",
        ),
        ("bg_malformed_tail", malformed_tail.as_str()),
    ] {
        let task = completing_task(&rt, id, &checkout).await;
        finalize(&rt, &task, text).await;
        assert_eq!(saved_text(&rt, &task), text);
        assert_eq!(calls(), 0, "{id} has no result object to annotate");
    }

    let recovering = completing_task(&rt, "bg_recover", &checkout).await;
    rt.store
        .snapshot_result(&SnapshotTaskResultInput {
            background_task_id: recovering.background_task_id.clone(),
            result_text: Some(DECLARATION.into()),
            source_session_id: recovering.session_id.clone().unwrap(),
            snapshotted_at: now_ms(),
            ..Default::default()
        })
        .unwrap()
        .unwrap();
    assert!(
        rt.work
            .recover_one_completing(rt.work_context().ports, &recovering, true)
            .await
    );
    assert_eq!(saved_text(&rt, &recovering), DECLARATION);
    assert_eq!(calls(), 0, "a current snapshot cannot be annotated again");

    let valid = completing_task(&rt, "bg_valid", &checkout).await;
    let other = completing_task(&rt, "bg_unrelated", &checkout).await;
    let valid_id = valid.background_task_id.clone();
    let active = tokio::spawn({
        let rt = rt.clone();
        async move { finalize(&rt, &valid, DECLARATION).await }
    });
    tokio::time::timeout(Duration::from_secs(3), async {
        while !root.join("calls").is_file() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        finalize(&rt, &other, "another completion").await;
    })
    .await
    .expect("another completion should snapshot while the Git child is held");
    assert_eq!(saved_text(&rt, &other), "another completion");
    assert!(!root.join("forced-exit").exists(), "Git must still be held");
    assert!(!active.is_finished());
    std::fs::write(root.join("release"), "").unwrap();
    active.await.unwrap();

    assert_eq!(calls(), 1);
    assert_eq!(
        std::fs::read_to_string(root.join("calls")).unwrap(),
        "status\n"
    );
    let valid = rt.store.get_task(&valid_id).unwrap().unwrap();
    let report =
        prefrontal_base::delivery::work_surface_delivery_value(Some(&saved_text(&rt, &valid)));
    assert_eq!(report["stray_dirty_paths"], json!(["stray.txt"]));
}

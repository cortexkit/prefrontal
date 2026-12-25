//! Worktrees of tasks: waiting for their removal, and what a launch recorded.

use std::path::{Path, PathBuf};
use std::time::Duration;

use prefrontal_base::clock::now_ms;
use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core::manager::task_record::RecordTaskInput;
use serde_json::json;

use crate::manager_runtime::ManagerRuntime;
use crate::test_runtime::git::init_git_repo;

pub async fn wait_for_worktree_removal(path: &str) {
    // Removal runs git in the background; on a loaded machine that takes seconds, so the
    // bound is generous and a removal that does finish returns at once.
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    while std::time::Instant::now() < deadline {
        if !std::path::Path::new(path).exists() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("worktree was not removed: {path}");
}

pub fn assert_scratch_reclaim_root(rt: &ManagerRuntime) -> PathBuf {
    let root = PathBuf::from(rt.core_ctx.worktrees.lock().unwrap().root.clone().unwrap());
    assert!(
        root.starts_with(prefrontal_test_support::scratch_root()),
        "reclaim tests must use scratch storage"
    );
    assert_ne!(root, rt.core_ctx.project_root);
    assert!(
        std::panic::catch_unwind(crate::worktree::default_worktree_root).is_err(),
        "test mode must refuse resolving the production worktree container"
    );
    root
}

/// Create a linked worktree of the runtime's repository and record a starting mason in
/// it. With `guide`, `.cortexkit/WORKER.md` is committed first, so the worker's worktree
/// carries the guide at its base commit the way a real launch does.
pub fn record_guide_launch(rt: &ManagerRuntime, task_id: &str, guide: Option<&str>) {
    init_git_repo(&rt.core_ctx.project_root);
    let git = |dir: &Path, args: &[&str]| {
        let status = std::process::Command::new("git")
            .arg("-C")
            .arg(dir)
            .args(args)
            .status()
            .unwrap();
        assert!(status.success(), "git {args:?} failed");
    };
    if let Some(guide) = guide {
        std::fs::create_dir_all(rt.core_ctx.project_root.join(".cortexkit")).unwrap();
        std::fs::write(rt.core_ctx.project_root.join(".cortexkit/WORKER.md"), guide).unwrap();
        git(&rt.core_ctx.project_root, &["add", ".cortexkit/WORKER.md"]);
        git(
            &rt.core_ctx.project_root,
            &["commit", "-q", "-m", "worker guide"],
        );
    }
    // Push protection refuses the primary checkout, so the worker needs its own
    // linked worktree, as every real mason has.
    let worktree = rt
        .core_ctx
        .project_root
        .with_extension(format!("{task_id}-wt"));
    let branch = format!("alfonso/task/{task_id}");
    git(
        &rt.core_ctx.project_root,
        &[
            "worktree",
            "add",
            "-q",
            "-b",
            &branch,
            worktree.to_str().unwrap(),
        ],
    );
    rt.store
        .record_task(
            &RecordTaskInput {
                background_task_id: task_id.into(),
                task_state: Some("starting".into()),
                worktree_json: Some(
                    json!({"path": worktree, "repoRoot": rt.core_ctx.project_root,
            "branch": branch, "baseSha": "base", "pendingCreate": false,
            "worktreeContextTemplate": "<worktree_context>ctx</worktree_context>"})
                    .to_string(),
                ),
                initial_prompt_json: Some(
                    json!({"parts":[{"type":"text","text":"TASK BRIEF"}]}).to_string(),
                ),
                ..Default::default()
            },
            now_ms(),
        )
        .unwrap();
}

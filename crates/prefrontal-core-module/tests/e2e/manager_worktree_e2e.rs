#![forbid(unsafe_code)]

//! Worktree lifecycle through a real daemon: a Mason runs in an isolated git worktree,
//! a dirty parent launches from HEAD with a notice, and finalize removes a clean worktree.
//!
//! `#[ignore]` by default (builds subc-core in ../subconscious, binds loopback):
//!   cargo test -p prefrontal-core-module --test e2e manager_worktree_e2e:: -- --ignored --test-threads=1

use crate::common;

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex};

use crate::manager_llm_runner_substrate_e2e::{
    publish_run_event, start_mason_rig, wait_for_task_state,
};
use common::host_rig::{LlmRunnerState, Rig};
use serde_json::json;
use tokio::time::{Duration, Instant};

/// A fresh git repo with one commit at `dir`.
fn init_repo(dir: &Path) {
    // Refuse to initialize inside an existing repository. A fixture repo is
    // always a fresh directory: reusing the primary checkout would no-op `git init`
    // and could write fixture identity into the primary .git/config.
    assert!(
        !dir.join(".git").exists(),
        "init_repo refuses {}: it already holds a .git",
        dir.display()
    );
    let run = |args: &[&str]| {
        let ok = Command::new("git")
            .args(args)
            .current_dir(dir)
            .output()
            .unwrap()
            .status
            .success();
        assert!(ok, "git {args:?} failed");
    };
    run(&["init", "-q", "-b", "main"]);
    std::fs::write(dir.join("README.md"), "hello\n").unwrap();
    run(&["add", "-A"]);
    // Identity per invocation, never written into the repository's config.
    run(&[
        "-c",
        "user.email=t@t.t",
        "-c",
        "user.name=t",
        "commit",
        "-q",
        "-m",
        "init",
    ]);
}

/// Fails `test` by name when `git` cannot run: these tests create real
/// worktrees, so without git they would otherwise prove nothing.
fn require_git(test: &str) {
    let available = Command::new("git")
        .arg("--version")
        .output()
        .map(|o| o.status.success())
        .unwrap_or(false);
    assert!(available, "{test} needs `git` on PATH and could not run it");
}

async fn request_mason_launch(rig: &mut Rig, title: &str) -> common::head_runner::WorkLaunch {
    rig.launch_work("parent-opencode", "do the thing", title)
        .await
}

fn runner_worktree(llm: &Arc<Mutex<LlmRunnerState>>, task_id: &str) -> PathBuf {
    let route_session = format!("alfonso:{task_id}");
    llm.lock()
        .unwrap()
        .send_routes
        .iter()
        .find(|(_, session)| session == &route_session)
        .expect("Broca received the initial prompt on the worker route")
        .0
        .canonicalize()
        .expect("the worker route's checkout exists")
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn mason_launch_creates_worktree_and_runs_session_there() {
    require_git("mason_launch_creates_worktree_and_runs_session_there");
    let wt_root = common::unique_temp_dir("prefrontal-core-wt-root");
    let (mut rig, llm, _runner, _aft) =
        start_mason_rig("prefrontal-core-wt", false, Some(&wt_root), init_repo).await;
    let repo = rig.project_root.clone();
    let remote = wt_root.join("remote.git");
    std::fs::create_dir_all(&remote).unwrap();
    assert!(!remote.join(".git").exists());
    // Tooling around the test (AFT's bash) can inject command-scope git config such as
    // core.hooksPath, which outranks the worktree's own refusing hook; test the worktree's
    // configuration, not the caller's override.
    let git = |dir: &Path, args: &[&str]| {
        let mut cmd = Command::new("git");
        for (key, _) in std::env::vars_os() {
            if key.to_string_lossy().starts_with("GIT_CONFIG") {
                cmd.env_remove(key);
            }
        }
        cmd.args(args)
            .current_dir(dir)
            .env("GIT_TERMINAL_PROMPT", "0")
            .output()
            .unwrap()
    };
    assert!(git(&remote, &["init", "--bare", "-q"]).status.success());
    assert!(git(
        &repo,
        &["remote", "add", "origin", remote.to_str().unwrap()]
    )
    .status
    .success());
    assert!(git(&repo, &["push", "origin", "main"]).status.success());
    let before = git(&remote, &["show-ref"]).stdout;

    let launched = request_mason_launch(&mut rig, "Scoped worktree checkout").await;
    let id = &launched.task_id;
    let task = rig.launch_wait_running(id).await;
    assert_eq!(task["taskState"], "running", "bound + running: {task}");

    // Broca received the prompt under the worktree bind, not the parent repo.
    let worker = runner_worktree(&llm, id);
    assert!(
        worker.starts_with(wt_root.canonicalize().unwrap()),
        "session ran in the worktree (got {}, root {})",
        worker.display(),
        wt_root.display()
    );
    assert_ne!(worker, repo, "NOT the parent repo dir");

    // The worktree directory + task branch exist on disk.
    let task = rig.task_state(id).await;
    assert_eq!(task["taskState"], "running");
    assert!(worker.exists(), "worktree dir on disk");
    let branches = String::from_utf8(
        Command::new("git")
            .args(["branch", "--list"])
            .current_dir(&repo)
            .output()
            .unwrap()
            .stdout,
    )
    .unwrap();
    assert!(
        branches.contains(&format!("alfonso/task/{id}")),
        "task branch exists: {branches}"
    );

    // The manager has installed containment before the host receives its prompt.
    assert!(git(&worker, &["tag", "scratch-v9.9.9"]).status.success());
    for args in [
        vec!["push", "origin", "HEAD:refs/heads/worker-proof"],
        vec!["push", "origin", "scratch-v9.9.9"],
        vec!["push", "--tags"],
        vec![
            "push",
            remote.to_str().unwrap(),
            "HEAD:refs/heads/explicit-proof",
        ],
    ] {
        let out = git(&worker, &args);
        assert!(!out.status.success(), "worker push escaped: {args:?}");
        assert_eq!(git(&remote, &["show-ref"]).stdout, before);
    }
    assert!(
        git(&repo, &["push", "origin", "main:refs/heads/operator-proof"])
            .status
            .success()
    );

    let _ = std::fs::remove_dir_all(&wt_root);
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn worktree_busy_status_scope_clears_a_false_stall_soft_gate() {
    require_git("worktree_busy_status_scope_clears_a_false_stall_soft_gate");
    let wt_root = common::unique_temp_dir("prefrontal-core-wt-stall-root");
    let (mut rig, llm, _runner, _aft) =
        start_mason_rig("prefrontal-core-wt-stall", false, Some(&wt_root), init_repo).await;

    let launched = request_mason_launch(&mut rig, "Scoped status read").await;
    let id = &launched.task_id;
    let task = rig.launch_wait_running(id).await;
    // The initial send went over the worker's route, bound to its existing checkout.
    runner_worktree(&llm, id);
    let run_id = {
        let mut runner = llm.lock().unwrap();
        let run_id = runner
            .active_run_id
            .clone()
            .expect("Broca admitted the initial send");
        runner.status_response = json!({"state": "idle", "run_id": run_id});
        let status = runner.status_response.clone();
        runner
            .status_responses_by_run
            .insert(run_id.clone(), status);
        runner.read_response = json!({
            "history_version": 1,
            "incarnation": "fixture-lineage",
            "messages": [{"ordinal": 0, "mid": "m1", "message": {
                "role": "assistant", "content": [{"type": "text", "text": "still working"}]
            }}],
            "lineage_state": {"last_run_id": run_id, "state": "idle"}
        });
        run_id
    };
    rig.sweep().await;
    let gated = rig
        .op(
            "manager.gate_eval",
            json!({
                "sessionId": task["sessionId"], "providerId": task["ownerProviderId"]
            }),
        )
        .await;
    assert_eq!(
        gated["completed"],
        json!(false),
        "missing stop soft-gates first: {gated}"
    );
    assert_eq!(rig.status().await["softGatedSessions"], json!(1));
    let prompts_before = {
        let mut runner = llm.lock().unwrap();
        runner.status_routes.clear();
        runner.status_response = json!({"state": "active", "run_id": run_id});
        let status = runner.status_response.clone();
        runner
            .status_responses_by_run
            .insert(run_id.clone(), status);
        runner.send_attempts.len()
    };

    // The bus event requests a fresh status read; it doesn't carry active status itself.
    publish_run_event(
        &mut rig,
        id,
        "run.steer_consumed",
        &run_id,
        json!({"submission_id": "resumed-work"}),
    )
    .await;
    let deadline = Instant::now() + common::SETUP_TIMEOUT;
    loop {
        let status = rig.status().await;
        if status["softGatedSessions"] == 0 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "active status left the worker soft-gated: {status}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Status probes go over an unscoped route, which names no folder. The probe
    // that cleared the gate is a session status read for the worker's own session.
    let status_routes = llm.lock().unwrap().status_routes.clone();
    assert!(
        status_routes
            .iter()
            .any(|(_, session)| session == &format!("alfonso:{id}")),
        "the status poll must read the worker's session: {status_routes:?}",
    );
    assert_eq!(
        rig.status().await["softGatedSessions"],
        json!(0),
        "with the scoped busy read the poll clears the soft gate; pre-fix this stayed soft-gated and later nudged",
    );
    assert_eq!(
        llm.lock().unwrap().send_attempts.len(),
        prompts_before,
        "clearing the false stall should avoid an extra prompt_session nudge",
    );

    let _ = std::fs::remove_dir_all(&wt_root);
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn dirty_parent_launches_from_head_and_names_uncommitted_entries() {
    require_git("dirty_parent_launches_from_head_and_names_uncommitted_entries");
    let wt_root = common::unique_temp_dir("prefrontal-core-wt-dirty-root");
    let (mut rig, llm, _runner, _aft) =
        start_mason_rig("prefrontal-core-wt-dirty", false, Some(&wt_root), init_repo).await;
    let repo = rig.project_root.clone();
    // Make the parent dirty.
    std::fs::write(repo.join("uncommitted.txt"), "x\n").unwrap();

    let res = request_mason_launch(&mut rig, "Dirty parent checkout").await;
    assert!(
        res.text
            .lines()
            .any(|line| line == "Not in the worker's base (uncommitted): uncommitted.txt"),
        "{}",
        res.text,
    );
    let task = rig.launch_wait_running(&res.task_id).await;
    assert_eq!(task["taskState"], "running");
    // The worktree is cut from HEAD, so the uncommitted file is not in it.
    let wt_dir = runner_worktree(&llm, &res.task_id);
    assert!(!wt_dir.join("uncommitted.txt").exists());

    let _ = std::fs::remove_dir_all(&wt_root);
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn finalize_removes_a_clean_integrated_worktree() {
    require_git("finalize_removes_a_clean_integrated_worktree");
    let wt_root = common::unique_temp_dir("prefrontal-core-wt-fin-root");
    let (mut rig, llm, _runner, _aft) =
        start_mason_rig("prefrontal-core-wt-fin", false, Some(&wt_root), init_repo).await;

    let launched = request_mason_launch(&mut rig, "Finalize worktree").await;
    let id = &launched.task_id;
    assert_eq!(rig.launch_wait_running(id).await["taskState"], "running");
    let wt_dir = runner_worktree(&llm, id);
    assert!(wt_dir.exists());

    // Register the worker with the status poller before delivering the runner's ending.
    rig.sweep().await;
    let run_id = {
        let mut runner = llm.lock().unwrap();
        let run_id = runner
            .active_run_id
            .clone()
            .expect("Broca admitted the initial send");
        let outcome = json!({
            "state": "error", "run_id": run_id, "reason": "error", "error": {"message": "engine crashed"}
        });
        runner.status_response = outcome.clone();
        runner
            .status_responses_by_run
            .insert(run_id.clone(), outcome);
        runner.read_response = json!({
            "history_version": 1,
            "incarnation": "fixture-lineage",
            "messages": [],
            "lineage_state": {"last_run_id": run_id, "state": "error", "reason": "Error", "error": {"message": "engine crashed"}}
        });
        run_id
    };
    publish_run_event(
        &mut rig,
        id,
        "run.ended",
        &run_id,
        json!({"terminal": "error"}),
    )
    .await;
    assert_eq!(
        wait_for_task_state(&mut rig, id, "error").await["taskState"],
        "error",
        "crash-terminalized"
    );

    // The worktree is clean + at base (no commits), so finalize accepts and schedules removal.
    let fin = rig
        .op("manager.finalize", json!({ "backgroundTaskId": id }))
        .await;
    assert_eq!(fin["ok"], json!(true), "clean worktree finalizes: {fin}");
    assert_eq!(fin["worktreeRemovalScheduled"], json!(true));

    // Removal is backgrounded; poll briefly for the directory to disappear.
    let mut gone = false;
    for _ in 0..20 {
        if !wt_dir.exists() {
            gone = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    assert!(gone, "worktree directory removed by finalize");

    let _ = std::fs::remove_dir_all(&wt_root);
}

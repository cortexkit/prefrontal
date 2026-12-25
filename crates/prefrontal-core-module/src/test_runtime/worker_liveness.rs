//! Workers that finished, wait or stopped moving, for the checks that watch them.

use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};

use prefrontal_core::ask::store::AskStore;
use prefrontal_core::effects::dispatch::DispatchOutcome;
use prefrontal_core::manager::candidacy::SessionCandidacy;
use prefrontal_core::manager::store::{ManagerTaskStore, TaskCasOutcome, TaskStateUpdate};
use prefrontal_core::manager::task_record::RecordTaskInput;
use prefrontal_process::Command;
use serde_json::{json, Value};

use crate::manager_runtime::ManagerRuntime;
use crate::test_runtime::git::init_git_repo;
use crate::test_runtime::head_notices::register_parent_head;
use crate::test_runtime::runtime::runtime;

pub fn completed_undeclared_task_fixture(
    task_id: &str,
) -> (Arc<ManagerRuntime>, std::path::PathBuf) {
    let rt = runtime();
    let repo = rt.core_ctx.project_root.join(format!("{task_id}-worktree"));
    let base_sha = init_git_repo(&repo);
    std::fs::write(repo.join("README.md"), "finished work\n").unwrap();
    let status = Command::new("git")
        .arg("-C")
        .arg(&repo)
        .args(["commit", "-am", "mason: finish specimen"])
        .status()
        .unwrap();
    assert!(status.success());
    let branch = Command::new("git")
        .arg("-C")
        .arg(&repo)
        .args(["branch", "--show-current"])
        .output()
        .unwrap();
    assert!(branch.status.success());
    let branch = String::from_utf8(branch.stdout).unwrap().trim().to_string();
    let task = rt
        .store
        .record_task(
            &RecordTaskInput {
                background_task_id: task_id.to_string(),
                status_snapshot: "running".into(),
                task_state: Some("running".into()),
                owner_provider_id: Some("prov".into()),
                worktree_json: Some(
                    json!({
                        "path": repo.to_string_lossy(),
                        "branch": branch,
                        "baseSha": base_sha,
                        "repoRoot": repo.to_string_lossy(),
                    })
                    .to_string(),
                ),
                ..Default::default()
            },
            1,
        )
        .unwrap();
    assert!(matches!(
        rt.store
            .update_task_state(
                task_id,
                &TaskStateUpdate {
                    started_at: Some(1),
                    ..Default::default()
                },
                task.row_version,
                1,
            )
            .unwrap(),
        TaskCasOutcome::Applied { .. }
    ));
    let started = rt.store.get_task(task_id).unwrap().unwrap();
    assert!(matches!(
        rt.store
            .set_task_session(task_id, &format!("ses_{task_id}"), started.row_version, 1,)
            .unwrap(),
        TaskCasOutcome::Applied { .. }
    ));
    (rt, repo)
}

pub fn record_worker_parent_wait_ask(
    rt: &ManagerRuntime,
    task_id: &str,
    session_id: &str,
    ask_id: &str,
    asked_at: i64,
) {
    let input: prefrontal_core::ask::types::RecordAskInput = serde_json::from_value(json!({
        "requestID": ask_id,
        "recipientKind": "parent_session",
        "askerSessionID": session_id,
        "taskID": task_id,
        "parentSessionID": "ses_parent",
        "question": "May I commit and deliver after your gates finish?",
        "blocking": true,
        "askedAt": asked_at,
    }))
    .unwrap();
    AskStore::record(rt.store.as_ref(), &input).unwrap();
}

/// `seed_unconditional_completion_sweep_task` with an explicit creation time, for fixtures
/// whose transcript messages are older than the stale-update cutoff. A run's declaration only
/// counts when the host wrote it at or after the run anchor, and a worker cannot write before
/// its task exists, so such fixtures must create the task before their first message.
#[allow(clippy::too_many_arguments)]
pub fn seed_unconditional_completion_sweep_task_created_at(
    rt: &ManagerRuntime,
    task_id: &str,
    session_id: &str,
    state: &str,
    updated_at: i64,
    parent_session_id: Option<&str>,
    progress: Option<Value>,
    created_at: i64,
) {
    let recorded = rt
        .store
        .record_task(
            &RecordTaskInput {
                background_task_id: task_id.into(),
                parent_session_id: parent_session_id.map(str::to_string),
                agent: Some("mason".into()),
                task_state: Some(state.into()),
                status_snapshot: state.into(),
                owner_provider_id: Some("prov-unconditional-sweep".into()),
                parent_provider_id: Some("prov-unconditional-sweep".into()),
                ..Default::default()
            },
            created_at,
        )
        .unwrap();
    rt.store
        .set_task_session(task_id, session_id, recorded.row_version, updated_at - 1)
        .unwrap();
    if let Some(progress) = progress {
        let bound = rt.store.get_task(task_id).unwrap().unwrap();
        rt.store
            .update_task_state(
                task_id,
                &TaskStateUpdate {
                    progress_json: Some(progress.to_string()),
                    ..Default::default()
                },
                bound.row_version,
                updated_at,
            )
            .unwrap();
    }
}

pub fn owned_runner_stall_fixture(id: &str) -> Arc<ManagerRuntime> {
    use crate::worker_liveness::stall_watchdog::ProgressProbe;
    let rt = runtime();
    seed_stall_watch_worker(
        &rt,
        id,
        0,
        ProgressProbe {
            worktree_present: true,
            ..Default::default()
        },
        None,
    );
    let c = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    c.execute(
        "INSERT INTO work_owner(kind,id,agent_id,created_at)
        SELECT 'task',?1,agent_id,?2 FROM session_owner WHERE session=?3 LIMIT 1",
        rusqlite::params![id, STALL_WATCH_NOW, format!("ses_parent_{id}")],
    )
    .unwrap();
    script_stall_watch_broca_step(&rt, id, None);
    rt.store
        .record_owned_run_start(&format!("ses_{id}"), "run_model_progress", STALL_WATCH_NOW)
        .unwrap();
    rt
}

pub fn linked_worker_checkout(rt: &ManagerRuntime, label: &str) -> (PathBuf, String) {
    let primary = rt.core_ctx.project_root.join(format!("{label}-primary"));
    let base = init_git_repo(&primary);
    let worker = rt.core_ctx.project_root.join(label);
    assert!(Command::new("git")
        .current_dir(&primary)
        .args(["worktree", "add", "-qb", "fixture-worker"])
        .arg(&worker)
        .status()
        .unwrap()
        .success());
    let mut record = crate::worktree::TaskWorktree::new(
        worker.to_string_lossy().into(),
        "fixture-worker".into(),
        base,
        primary.to_string_lossy().into(),
        false,
        false,
        vec![],
    );
    record.bind_git_and_protect().unwrap();
    (worker, serde_json::to_string(&record).unwrap())
}

pub fn seed_probe_worker(
    rt: &ManagerRuntime,
    task_id: &str,
    session_id: &str,
    agent: &str,
    worktree_json: Option<String>,
    now: i64,
) {
    let recorded = rt
        .store
        .record_task(
            &RecordTaskInput {
                background_task_id: task_id.into(),
                parent_session_id: Some(format!("{session_id}_parent")),
                agent: Some(agent.into()),
                status_snapshot: "running".into(),
                task_state: Some("running".into()),
                owner_provider_id: Some("prov-probe".into()),
                parent_provider_id: Some("prov-probe".into()),
                worktree_json,
                ..Default::default()
            },
            now,
        )
        .unwrap();
    rt.store
        .set_task_session(task_id, session_id, recorded.row_version, now + 1)
        .unwrap();
    let bound = rt.store.get_task(task_id).unwrap().unwrap();
    rt.store
        .update_task_state(
            task_id,
            &TaskStateUpdate {
                started_at: Some(now),
                ..Default::default()
            },
            bound.row_version,
            now + 2,
        )
        .unwrap();
    rt.work.insert_candidacy(
        rt.work_context().ports,
        session_id.into(),
        SessionCandidacy::new(now, "prov-probe".into(), None),
    );
}

/// Fixed machine facts for the stall watchdog: what the commit/worktree probe and the
/// process probe report, and how often the process probe ran.
pub struct StallWatchScriptedProbe {
    pub progress: Mutex<crate::worker_liveness::stall_watchdog::ProgressProbe>,
    pub confirmed_progress: Mutex<Option<crate::worker_liveness::stall_watchdog::ProgressProbe>>,
    pub process: Mutex<Option<crate::worker_liveness::stall_watchdog::ProcessEvidence>>,
    pub process_calls: std::sync::atomic::AtomicUsize,
    pub process_delay: Mutex<std::time::Duration>,
    pub progress_delay: Mutex<std::time::Duration>,
}

impl crate::worker_liveness::stall_watchdog::StallProbe for StallWatchScriptedProbe {
    fn confirm_progress(
        &self,
        _worktree: &std::path::Path,
        _base_sha: &str,
        _deadline: std::time::Instant,
    ) -> crate::worker_liveness::stall_watchdog::ProgressProbe {
        self.confirmed_progress
            .lock()
            .unwrap()
            .clone()
            .unwrap_or_else(|| self.progress.lock().unwrap().clone())
    }
    fn progress(
        &self,
        _worktree: &std::path::Path,
        _base_sha: &str,
        _deadline: std::time::Instant,
    ) -> crate::worker_liveness::stall_watchdog::ProgressProbe {
        std::thread::sleep(*self.progress_delay.lock().unwrap());
        self.progress.lock().unwrap().clone()
    }

    fn process(
        &self,
        _tool: &crate::worker_liveness::stall_watchdog::InFlightTool,
        _worktree: Option<&std::path::Path>,
        _now: i64,
        _deadline: std::time::Instant,
    ) -> crate::worker_liveness::stall_watchdog::ProcessProbe {
        use crate::worker_liveness::stall_watchdog::ProcessProbe;
        self.process_calls.fetch_add(1, Ordering::SeqCst);
        // A hung `ps` that ignores its deadline: only the caller's bound can end the wait.
        std::thread::sleep(*self.process_delay.lock().unwrap());
        match self.process.lock().unwrap().clone() {
            Some(evidence) => ProcessProbe::Found(evidence),
            None => ProcessProbe::NotFound,
        }
    }
}

pub const STALL_WATCH_NOW: i64 = 1_790_000_000_000;

/// A running mason with a parent, a worktree and a session, started `started_ago` before
/// [`STALL_WATCH_NOW`], plus a scripted probe installed on the runtime.
pub fn seed_stall_watch_worker(
    rt: &Arc<ManagerRuntime>,
    task_id: &str,
    started_ago: i64,
    progress: crate::worker_liveness::stall_watchdog::ProgressProbe,
    process: Option<crate::worker_liveness::stall_watchdog::ProcessEvidence>,
) -> Arc<StallWatchScriptedProbe> {
    register_parent_head(rt, &format!("ses_parent_{task_id}"));
    let (_, worktree_json) = linked_worker_checkout(rt, task_id);
    let started_at = STALL_WATCH_NOW - started_ago;
    let recorded = rt
        .store
        .record_task(
            &RecordTaskInput {
                background_task_id: task_id.into(),
                parent_session_id: Some(format!("ses_parent_{task_id}")),
                agent: Some("mason".into()),
                status_snapshot: "running".into(),
                task_state: Some("running".into()),
                owner_provider_id: Some("prov-stall-watch".into()),
                parent_provider_id: Some("prov-stall-watch".into()),
                worktree_json: Some(worktree_json),
                ..Default::default()
            },
            started_at - 1,
        )
        .unwrap();
    rt.store
        .set_task_session(
            task_id,
            &format!("ses_{task_id}"),
            recorded.row_version,
            started_at,
        )
        .unwrap();
    let bound = rt.store.get_task(task_id).unwrap().unwrap();
    rt.store
        .update_task_state(
            task_id,
            &TaskStateUpdate {
                started_at: Some(started_at),
                ..Default::default()
            },
            bound.row_version,
            started_at,
        )
        .unwrap();
    let probe = Arc::new(StallWatchScriptedProbe {
        progress: Mutex::new(progress),
        confirmed_progress: Mutex::new(None),
        process: Mutex::new(process),
        process_calls: std::sync::atomic::AtomicUsize::new(0),
        process_delay: Mutex::new(std::time::Duration::ZERO),
        progress_delay: Mutex::new(std::time::Duration::ZERO),
    });
    rt.work.stall_watchdog.set_probe(probe.clone());
    // Keep the old watchdog's notice contract covered for unowned legacy
    // executions; owned executions retain the verdict but use one new cadence.
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
        .unwrap()
        .execute(
            "DELETE FROM work_owner WHERE kind='task' AND id=?1",
            [task_id],
        )
        .unwrap();
    rt.work.stall_watchdog.set_config_override(Some(
        crate::worker_liveness::stall_watchdog::StallWatchdogConfig::default(),
    ));
    *rt.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::Result {
        result_json: "{}".into(),
    });
    probe
}

pub fn script_stall_watch_broca_step(rt: &ManagerRuntime, task_id: &str, step: Option<Value>) {
    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    conn.execute("UPDATE manager_task SET owner_provider_id='substrate:broca', substrate='broca' WHERE background_task_id=?1", [task_id]).unwrap();
    rt.store
        .set_task_substrate_run_json(
            task_id,
            Some(
                &json!({
                    "active_run_id": "run_model_progress", "latest_run_id": "run_model_progress"
                })
                .to_string(),
            ),
            STALL_WATCH_NOW,
        )
        .unwrap();
    let mut reply = json!({"run_id": "run_model_progress", "state": "active"});
    if let Some(step) = step {
        reply["step"] = step;
    }
    *rt.work.llm_runner_status_override.lock().unwrap() =
        Some(crate::llm_runner_consumer::decode_run_status_reply_for_test(reply));
    rt.work
        .unconditional_completion_sweep_transcripts
        .lock()
        .unwrap()
        .insert(format!("ses_{task_id}"), vec![]);
}

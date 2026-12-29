use super::*;
use crate::runtime_tests::others::inbox_runner_head_queue::{CapturedSend, CapturedSender};
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime};

use super::super::sidekick_tool::{
    SidekickCall, SidekickCallerKind, SidekickEngine, SidekickToolCaller, SidekickToolReply,
};
use super::artifact_retention::{
    DirectorySweep, ANSWERS, ENTRIES_PER_BATCH, SWEEP_INTERVAL, TRACES,
};
use crate::sidekick::{lanes::LeadOutcome, FOREGROUND_WAIT};

const SESSION: &str = "pi-session";
const WORKER_WITH_CHECKOUT: &str = "bg_answer_checkout";

#[path = "sidekick_items_tests.rs"]
mod awaited_items;

#[test]
fn every_sidekick_error_reply_names_an_error_code_and_successes_name_none() {
    let body = SidekickToolReply::Error("turn_stopped: the calling head's turn stopped".into())
        .to_tool_result();
    assert_eq!(body["isError"], true);
    assert_eq!(body["errorCode"], "turn_stopped");
    assert_eq!(
        body["content"][0]["text"],
        "turn_stopped: the calling head's turn stopped"
    );
    let body = SidekickToolReply::Error("invalid sidekick arguments: bad".into()).to_tool_result();
    assert_eq!(body["errorCode"], "sidekick_failed");
    let body = SidekickToolReply::Completed("the answer".into()).to_tool_result();
    assert_eq!(
        body,
        json!({"content":[{"type":"text","text":"the answer"}],"isError":false})
    );
}

struct Fixture {
    _dir: ScratchDir,
    runtime: Arc<ManagerRuntime>,
    root: PathBuf,
    stream: std::sync::Mutex<Option<tokio::sync::mpsc::UnboundedReceiver<CapturedSend>>>,
}

/// A registered Pi runner head with a scripted native send receipt.
fn fixture() -> Fixture {
    let dir = ScratchDir::new("sidekick-detach");
    let root = dir.path().to_path_buf();
    let path = root.join("store.sqlite");
    let store = Arc::new(
        open_migrated_for_tests(&dev_descriptor("sidekick-detach", path.to_string_lossy()))
            .unwrap(),
    );
    let runtime = Arc::new(ManagerRuntime::new_for_tests(
        store,
        root.join("subc.json"),
        path,
        root.clone(),
    ));
    let stream = CapturedSender::register_landing(&runtime, SESSION, &root);
    Fixture {
        _dir: dir,
        runtime,
        root,
        stream: std::sync::Mutex::new(Some(stream)),
    }
}

impl Fixture {
    fn stream(&self) -> tokio::sync::mpsc::UnboundedReceiver<CapturedSend> {
        self.stream
            .lock()
            .unwrap()
            .take()
            .expect("one captured stream per fixture")
    }

    async fn tick(&self) {
        CapturedSender::elapse_quiet_window(&self.runtime);
        self.runtime.recover_inbox_on_boot();
        self.runtime.run_inbox_scheduler_pass().await;
        tokio::task::yield_now().await;
    }

    async fn next_send(
        &self,
        stream: &mut tokio::sync::mpsc::UnboundedReceiver<CapturedSend>,
    ) -> Option<CapturedSend> {
        loop {
            self.tick().await;
            tokio::select! {
                frame = stream.recv() => return frame,
                _ = tokio::time::sleep(std::time::Duration::from_millis(10)) => {}
            }
        }
    }
}

struct FnEngine<F>(F);

#[async_trait::async_trait]
impl<F, Fut> SidekickEngine for FnEngine<F>
where
    F: Fn(SidekickCall) -> Fut + Send + Sync,
    Fut: std::future::Future<Output = LeadOutcome> + Send + 'static,
{
    async fn run(&self, call: SidekickCall) -> LeadOutcome {
        (self.0)(call).await
    }
}

/// A scripted engine: each call runs the future `run` builds for it.
fn engine<F, Fut>(run: F) -> Arc<dyn SidekickEngine>
where
    F: Fn(SidekickCall) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = LeadOutcome> + Send + 'static,
{
    Arc::new(FnEngine(run))
}

fn completed(text: &str) -> LeadOutcome {
    LeadOutcome::Completed {
        text: text.into(),
        report: crate::sidekick::lanes::LaneReport {
            full_map_answer: None,
            lanes: vec![crate::sidekick::lanes::TaskResult::answered(text)],
        },
    }
}

#[tokio::test]
async fn attribution_ownerless_sidekick_requires_durable_start_before_engine_dispatch() {
    use prefrontal_core_store::attribution::{JobKind, JobStatus, Subject};
    let f = fixture();
    let mut caller = head("ownerless-sidekick-caller");
    caller.directory = f.root.clone();
    caller.attribution_project_id = Some("fixture-project".into());
    assert!(
        crate::entorhinal_sessions::initiating_agent(&f.runtime.store, &caller.session).is_none()
    );
    let store = f.runtime.store.clone();
    let reply = f
        .runtime
        .serve_sidekick_tool_with(
            engine(move |call| {
                let store = store.clone();
                async move {
                    let jobs = store
                        .attribution_read_with_job_facts(0, 100, true)
                        .unwrap()
                        .facts;
                    let start = jobs
                        .iter()
                        .find(|fact| {
                            matches!(&fact.subject,
                Subject::Job { job_kind: JobKind::Sidekick, id } if id == &call.request_id)
                        })
                        .unwrap();
                    assert_eq!(start.alfonso, None);
                    assert_eq!(start.project_id.as_deref(), Some("fixture-project"));
                    assert!(
                        matches!(&start.parent, Some(Subject::Session { harness, session, .. })
                if harness == "pi" && session == "ownerless-sidekick-caller")
                    );
                    assert_eq!(start.ended_at_ms, None);
                    completed("fixture answer")
                }
            }),
            Duration::from_secs(30),
            json!({"tasks":[{"explore":"read"}]}),
            caller.clone(),
            std::future::pending(),
        )
        .await;
    assert!(
        matches!(reply, SidekickToolReply::Completed(_)),
        "{reply:?}"
    );
    let page = f
        .runtime
        .store
        .attribution_read_with_job_facts(0, 100, true)
        .unwrap();
    let jobs: Vec<_> = page
        .facts
        .iter()
        .filter(|fact| {
            matches!(
                fact.subject,
                Subject::Job {
                    job_kind: JobKind::Sidekick,
                    ..
                }
            )
        })
        .collect();
    assert_eq!(jobs.len(), 2);
    assert_eq!(jobs[1].status, Some(JobStatus::Succeeded));
    assert_eq!(jobs[1].supersedes.as_ref(), Some(&jobs[0].fact_id));

    rusqlite::Connection::open(f.root.join("store.sqlite"))
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER reject_fixture_sidekick_start BEFORE INSERT ON agent_sidekick_work
         BEGIN SELECT RAISE(ABORT,'fixture start write failure'); END;",
        )
        .unwrap();
    let reply = f
        .runtime
        .serve_sidekick_tool_with(
            engine(|_| async {
                panic!("a sidekick with no committed start must not reach its engine");
            }),
            Duration::from_secs(30),
            json!({"tasks":[{"explore":"read"}]}),
            caller,
            std::future::pending(),
        )
        .await;
    assert!(
        matches!(reply, SidekickToolReply::Refused { code, details, .. }
        if code == "store_error" && details["retryable"] == true)
    );
    assert!(f
        .runtime
        .store
        .attribution_read_with_job_facts(page.through, 100, true)
        .unwrap()
        .facts
        .is_empty());
}

fn worker(session: &str) -> SidekickToolCaller {
    SidekickToolCaller {
        attribution_project_id: None,
        kind: SidekickCallerKind::Worker,
        session: session.into(),
        harness: "broca".into(),
        directory: PathBuf::from("/worker/checkout"),
        checkout: None,
        call_key: None,
        worker_call: None,
    }
}

fn head(session: &str) -> SidekickToolCaller {
    SidekickToolCaller {
        attribution_project_id: None,
        kind: SidekickCallerKind::Head,
        session: session.into(),
        harness: "pi".into(),
        directory: PathBuf::from("/head/checkout"),
        checkout: None,
        call_key: Some(format!("call-key-{session}")),
        worker_call: None,
    }
}

fn caller(session: &str) -> Value {
    json!({ "callerSession": session, "callerHarness": "pi" })
}

/// Records a running-or-finished Broca worker task owned by `session`, which
/// is how core recognises a session as a worker's (notices to it steer).
fn seed_broca_worker(fixture: &Fixture, task_id: &str, session: &str, state: &str) {
    seed_broca_worker_with_worktree(fixture, task_id, session, state, None);
}

fn seed_broca_worker_with_worktree(
    fixture: &Fixture,
    task_id: &str,
    session: &str,
    state: &str,
    worktree_json: Option<String>,
) {
    let task = prefrontal_core::manager::RecordTaskInput {
        background_task_id: task_id.into(),
        parent_session_id: Some(SESSION.into()),
        parent_provider_id: Some("prov".into()),
        agent: Some("explore".into()),
        owner_provider_id: Some(prefrontal_core::manager::substrate::BROCA_SUBSTRATE_OWNER.into()),
        model_json: Some(r#"{"providerID":"openai","modelID":"gpt-5"}"#.into()),
        substrate: Some("broca".into()),
        status_snapshot: state.into(),
        task_state: Some(state.into()),
        worktree_json,
        ..Default::default()
    };
    fixture.runtime.store.record_task(&task, now_ms()).unwrap();
    let row = fixture.runtime.store.get_task(task_id).unwrap().unwrap();
    fixture
        .runtime
        .store
        .set_task_session(task_id, session, row.row_version, now_ms())
        .unwrap();
}

fn seed_worker_checkout(fixture: &Fixture, session: &str) -> PathBuf {
    let worktree = fixture.root.join("worker-worktree");
    std::fs::create_dir_all(&worktree).unwrap();
    seed_broca_worker_with_worktree(
        fixture,
        WORKER_WITH_CHECKOUT,
        session,
        "running",
        Some(
            json!({
                "path": worktree,
                "repoRoot": fixture.root,
                "branch": "worker",
                "baseSha": "abc123"
            })
            .to_string(),
        ),
    );
    worktree
}

async fn foreground_answer(
    fixture: &Fixture,
    caller: SidekickToolCaller,
    answer: &str,
) -> (String, String) {
    let (id, reply) = foreground_reply(fixture, caller, completed(answer)).await;
    let SidekickToolReply::Completed(text) = reply else {
        panic!("expected the answer, got {reply:?}");
    };
    (id, text)
}

async fn foreground_reply(
    fixture: &Fixture,
    caller: SidekickToolCaller,
    outcome: LeadOutcome,
) -> (String, SidekickToolReply) {
    let id = Arc::new(Mutex::new(String::new()));
    let engine_id = id.clone();
    let outcome = Mutex::new(Some(outcome));
    let reply = fixture
        .runtime
        .serve_sidekick_tool_with(
            engine(move |call| {
                *engine_id.lock().unwrap() = call.request_id;
                let outcome = outcome.lock().unwrap().take().unwrap();
                async move { outcome }
            }),
            FOREGROUND_WAIT,
            // The lanes tool form; the engine closure answers without reading it.
            json!({"tasks": [{"explore": "read"}]}),
            caller,
            std::future::pending(),
        )
        .await;
    let request_id = id.lock().unwrap().clone();
    (request_id, reply)
}

#[tokio::test]
async fn worker_answer_is_saved_in_its_worktree_and_the_reply_names_it() {
    let fixture = fixture();
    let checkout = seed_worker_checkout(&fixture, "worker-answer");
    let mut caller = worker("worker-answer");
    caller.directory = fixture.root.clone();
    let answer = "Conclusions:\n\n完整答案\n{\"count\": 42}\n";
    let (id, text) = foreground_answer(&fixture, caller, answer).await;
    let relative = format!(".cortexkit/sidekick-answers/{id}.md");
    assert_eq!(
        std::fs::read(checkout.join(&relative)).unwrap(),
        answer.as_bytes()
    );
    assert_eq!(text, format!("{answer}\n\nFull answer saved at {relative}"));
    assert!(!fixture.root.join(&relative).exists());
}

#[tokio::test]
async fn worker_sidekick_inline_overflow_names_only_its_checkout() {
    let fixture = fixture();
    let session = "worker-inline-overflow";
    let checkout = seed_worker_checkout(&fixture, session);
    let answer = "worker evidence 文\n".repeat(10_000);
    let (id, text) = foreground_answer(&fixture, worker(session), &answer).await;
    let relative = format!(".cortexkit/sidekick-answers/{id}.md");
    let (preview, continuation) = text
        .split_once(&format!("\n{}\n", crate::tool_result_pages::MORE_NOTICE))
        .unwrap();
    assert!(answer.starts_with(preview) && preview.len() < answer.len());
    assert_eq!(
        serde_json::from_str::<Value>(continuation).unwrap()["read_saved_path"],
        relative
    );
    assert!(!text.contains(
        fixture
            .runtime
            .sidekick_answer_directory()
            .to_str()
            .unwrap()
    ));
    assert_eq!(
        std::fs::read_to_string(checkout.join(relative)).unwrap(),
        answer
    );
}

#[tokio::test]
async fn worker_sidekick_inline_overflow_never_points_to_an_unreadable_durable_copy() {
    let fixture = fixture();
    let session = "worker-inline-write-error";
    let checkout = seed_worker_checkout(&fixture, session);
    std::fs::write(checkout.join(".cortexkit"), "not a directory").unwrap();
    let answer = "worker evidence 文\n".repeat(10_000);
    let data_directory = fixture.runtime.sidekick_answer_directory();
    let mut mapped = completed("map preview");
    if let LeadOutcome::Completed { report, .. } = &mut mapped {
        report.full_map_answer = Some(answer.clone());
    }
    for outcome in [completed(&answer), mapped] {
        let (id, reply) = foreground_reply(&fixture, worker(session), outcome).await;
        let SidekickToolReply::Error(text) = &reply else {
            panic!("the worker needs a storage error, not a data-folder pointer: {reply:?}");
        };
        assert!(text.contains("checkout"), "{text}");
        assert!(!text.contains(data_directory.to_str().unwrap()), "{text}");
        assert_eq!(
            std::fs::read_to_string(data_directory.join(format!("{id}.md"))).unwrap(),
            answer
        );
        assert!(fixture
            .runtime
            .queue_lost_foreground_sidekick_reply(&id, session, &reply));
        let recovered = fixture
            .runtime
            .sidekick_result_status(&id, &id, Some(session), true)
            .unwrap();
        assert_eq!(recovered["task"]["researchResult"], answer);
        assert!(recovered["task"]["researchResultPath"].is_null());
    }
}

#[tokio::test]
async fn a_saved_sidekick_answer_leaves_a_repository_without_cortexkit_ignore_rules_clean() {
    let fixture = fixture();
    let checkout = seed_worker_checkout(&fixture, "worker-ignored-answer");
    std::fs::write(checkout.join(".gitignore"), "/unrelated\n").unwrap();
    for args in [
        vec!["init", "-q"],
        vec!["add", ".gitignore"],
        vec![
            "-c",
            "user.name=Fixture",
            "-c",
            "user.email=fixture@example.com",
            "-c",
            "commit.gpgsign=false",
            "commit",
            "-qm",
            "fixture",
        ],
    ] {
        let output = std::process::Command::new("git")
            .args(args)
            .current_dir(&checkout)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    let (id, _) =
        foreground_answer(&fixture, worker("worker-ignored-answer"), "ignored answer").await;
    assert_eq!(
        std::fs::read(checkout.join(format!(".cortexkit/sidekick-answers/{id}.md"))).unwrap(),
        b"ignored answer"
    );
    let output = std::process::Command::new("git")
        .args([
            "-c",
            "core.excludesFile=/dev/null",
            "status",
            "--porcelain",
            "--untracked-files=all",
        ])
        .current_dir(checkout)
        .output()
        .unwrap();
    assert!(output.status.success());
    assert_eq!(String::from_utf8(output.stdout).unwrap(), "");
}

#[tokio::test]
async fn head_answer_is_saved_in_the_registered_project_not_the_research_directory() {
    let fixture = fixture();
    let research = fixture.root.join("research-directory");
    std::fs::create_dir_all(&research).unwrap();
    let mut caller = head(SESSION);
    caller.directory = research.clone();
    let (id, text) = foreground_answer(&fixture, caller, "head answer").await;
    let relative = format!(".cortexkit/sidekick-answers/{id}.md");
    assert_eq!(
        std::fs::read(fixture.root.join(&relative)).unwrap(),
        b"head answer"
    );
    assert!(text.contains(&format!("Full answer saved at {relative}")));
    assert!(!research.join(relative).exists());
}

#[tokio::test]
async fn a_failed_checkout_write_still_delivers_the_full_answer() {
    let fixture = fixture();
    let checkout = seed_worker_checkout(&fixture, "worker-failed-write");
    std::fs::write(checkout.join(".cortexkit"), "not a directory").unwrap();
    let (_, text) =
        foreground_answer(&fixture, worker("worker-failed-write"), "the full answer").await;
    assert_eq!(
        text,
        "the full answer\n\nFull answer file couldn't be written."
    );
}

/// The core-served tool answers heads and Broca workers alike, so it no
/// longer requires the caller to be a running Broca worker task. It still
/// refuses a request with no text before recording anything.
#[tokio::test]
async fn a_sidekick_call_needs_no_running_worker_task_but_refuses_an_empty_request() {
    let fixture = fixture();
    for request in [
        json!({"tasks": [{"explore": ""}]}),
        json!({"tasks": [{"explore": "   "}]}),
        json!({}),
    ] {
        let reply = fixture
            .runtime
            .serve_sidekick_tool_with(
                engine(|_| async { completed("unused") }),
                FOREGROUND_WAIT,
                request,
                worker(SESSION),
                std::future::pending(),
            )
            .await;
        assert!(matches!(reply, SidekickToolReply::Error(_)), "{reply:?}");
    }
    assert!(fixture
        .runtime
        .store
        .sidekick_items_to_recover()
        .unwrap()
        .is_empty());
    seed_broca_worker(
        &fixture,
        "bg_sidekick_finished",
        "finished-worker",
        "completed",
    );
    let reply = fixture
        .runtime
        .serve_sidekick_tool_with(
            engine(|_| async { completed("the answer") }),
            FOREGROUND_WAIT,
            json!({"tasks": [{"explore": "read src/lib.rs"}]}),
            worker("finished-worker"),
            std::future::pending(),
        )
        .await;
    assert_eq!(reply, SidekickToolReply::Completed("the answer".into()));
}

#[tokio::test]
async fn a_sidekick_call_refuses_bad_titles_by_name_before_running() {
    let fixture = fixture();
    for (title, reason) in [
        (json!(""), "1-80 Unicode scalar values"),
        (json!("🦀".repeat(81)), "1-80 Unicode scalar values"),
        (json!(" "), "leading or trailing whitespace"),
        (json!(" leading"), "leading or trailing whitespace"),
        (json!("trailing\u{2003}"), "leading or trailing whitespace"),
        (json!("\tleading"), "leading or trailing whitespace"),
        (json!("trailing\n"), "leading or trailing whitespace"),
        (json!("line\nbreak"), "control characters"),
        (json!("tab\there"), "control characters"),
        (json!("delete\u{7f}"), "control characters"),
        (json!("next\u{85}line"), "control characters"),
        (json!(null), "must be a string"),
        (json!(42), "must be a string"),
    ] {
        let reply = fixture
            .runtime
            .serve_sidekick_tool_with(
                engine(|_| async { panic!("invalid titles must not start research") }),
                FOREGROUND_WAIT,
                json!({"tasks": [{"explore": "Read the retry code"}], "title": title}),
                worker(SESSION),
                std::future::pending(),
            )
            .await;
        let SidekickToolReply::Error(error) = reply else {
            panic!("accepted bad title {title}: {reply:?}");
        };
        assert!(error.contains("sidekick title"), "{title}: {error}");
        assert!(error.contains(reason), "{title}: {error}");
    }
    assert!(fixture
        .runtime
        .store
        .sidekick_items_to_recover()
        .unwrap()
        .is_empty());
}

#[test]
fn inline_sidekick_trace_is_durable_without_detaching_or_copying_the_answer() {
    let fixture = fixture();
    let guard = fixture
        .runtime
        .sidekick_inflight_begin("sk_inline_trace", &caller(SESSION))
        .unwrap()
        .unwrap();
    fixture.runtime.record_sidekick_trace(
        "sk_inline_trace",
        "Review comments under 700 words.",
        &json!({"lead": {"sessions": [{"session": "sidekick-lead-1"}]}}),
    );
    let trace: Value = serde_json::from_slice(
        &std::fs::read(fixture.root.join("sidekick-traces/sk_inline_trace.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(trace["requestId"], "sk_inline_trace");
    assert_eq!(
        trace["research"]["lead"]["sessions"][0]["session"],
        "sidekick-lead-1"
    );
    assert_eq!(trace["request"], "Review comments under 700 words.");
    assert_eq!(trace["requestTruncated"], false);
    assert_eq!(trace["caps"]["words"], 699);
    assert!(!trace.to_string().contains("answer prose"));
    assert!(!guard.settle().unwrap().detached);
    assert!(missing_item(&fixture.runtime, "sk_inline_trace", SESSION));
    fixture
        .runtime
        .record_sidekick_trace("../escape", "request", &json!({}));
    assert!(!fixture.root.join("escape.json").exists());
}

#[test]
fn sidekick_trace_pruning_removes_old_files_but_keeps_new_files() {
    let scratch = ScratchDir::new("sidekick-trace-prune");
    let directory = scratch.path().join("sidekick-traces");
    std::fs::create_dir(&directory).unwrap();
    let now = std::time::SystemTime::now();
    let old_time = now - TRACES.age - Duration::from_secs(1);

    let old = directory.join("old.json");
    std::fs::write(&old, "old").unwrap();
    set_trace_modified(&old, old_time);
    let new = directory.join("new.json");
    std::fs::write(&new, "recent").unwrap();

    let non_json = directory.join("keep.txt");
    std::fs::write(&non_json, "not a trace").unwrap();
    set_trace_modified(&non_json, old_time);
    let nested_directory = directory.join("nested");
    std::fs::create_dir(&nested_directory).unwrap();
    let nested = nested_directory.join("old.json");
    std::fs::write(&nested, "nested").unwrap();
    set_trace_modified(&nested, old_time);

    let (removed, bytes, work) =
        DirectorySweep::default().prune_traces(&directory, Instant::now(), now);

    assert_eq!(removed, 1);
    assert_eq!(bytes, 3);
    assert_eq!(work.examined, 4);
    assert!(!old.exists());
    assert!(new.exists());
    assert!(non_json.exists());
    assert!(nested.exists());
}

#[test]
fn sidekick_trace_pruning_skips_repeat_scan_within_an_hour() {
    let scratch = ScratchDir::new("sidekick-trace-prune-throttle");
    let directory = scratch.path().join("sidekick-traces");
    std::fs::create_dir(&directory).unwrap();
    let file_now = std::time::SystemTime::now();
    let old_time = file_now - TRACES.age - Duration::from_secs(1);
    let old = directory.join("old.json");
    std::fs::write(&old, "old").unwrap();
    set_trace_modified(&old, old_time);

    let now = Instant::now();
    let mut sweep = DirectorySweep::default();
    let (removed, bytes, _) = sweep.prune_traces(&directory, now, file_now);
    assert_eq!((removed, bytes), (1, 3));
    assert!(!old.exists());
    std::fs::write(&old, "old").unwrap();
    set_trace_modified(&old, old_time);
    let (_, _, work) = sweep.prune_traces(&directory, now + SWEEP_INTERVAL / 2, file_now);
    assert_eq!(work.examined, 0);
    assert!(old.exists());
    assert_eq!(
        sweep
            .prune_traces(&directory, now + SWEEP_INTERVAL, file_now)
            .0,
        1
    );
}

#[test]
fn sidekick_trace_pruning_limits_each_pass_to_500_files() {
    let scratch = ScratchDir::new("sidekick-trace-prune-limit");
    let directory = scratch.path().join("sidekick-traces");
    std::fs::create_dir(&directory).unwrap();
    let now = std::time::SystemTime::now();
    let old_time = now - TRACES.age - Duration::from_secs(1);
    for index in 0..=TRACES.max_candidates {
        let path = directory.join(format!("{index}.json"));
        std::fs::write(&path, "old").unwrap();
        set_trace_modified(&path, old_time);
    }

    let mut sweep = DirectorySweep::default();
    let monotonic_now = Instant::now();
    let (removed, _, work) = sweep.prune_traces(&directory, monotonic_now, now);
    assert_eq!(removed, TRACES.max_candidates);
    assert_eq!(work.stats, TRACES.max_candidates);
    assert_eq!(std::fs::read_dir(&directory).unwrap().count(), 1);
    let (removed, _, work) =
        sweep.prune_traces(&directory, monotonic_now + Duration::from_secs(1), now);
    assert_eq!(removed, 1);
    assert_eq!(work.examined, 1);
    assert_eq!(std::fs::read_dir(&directory).unwrap().count(), 0);
}

// A Unix symlink in the trace directory must not be pruned or followed.
#[cfg(unix)]
#[test]
fn sidekick_trace_pruning_skips_symlinks() {
    use std::os::unix::fs::symlink;

    let scratch = ScratchDir::new("sidekick-trace-prune-symlink");
    let directory = scratch.path().join("sidekick-traces");
    std::fs::create_dir(&directory).unwrap();
    let now = std::time::SystemTime::now();
    let target = scratch.path().join("outside.json");
    std::fs::write(&target, "target").unwrap();
    set_trace_modified(&target, now - TRACES.age - Duration::from_secs(1));
    let link = directory.join("linked.json");
    symlink(&target, &link).unwrap();

    let (removed, bytes, _) =
        DirectorySweep::default().prune_traces(&directory, Instant::now(), now);

    assert_eq!((removed, bytes), (0, 0));
    assert!(std::fs::symlink_metadata(&link)
        .unwrap()
        .file_type()
        .is_symlink());
    assert!(target.exists());
}

fn set_trace_modified(path: &std::path::Path, modified: std::time::SystemTime) {
    std::fs::File::options()
        .write(true)
        .open(path)
        .unwrap()
        .set_times(std::fs::FileTimes::new().set_modified(modified))
        .unwrap();
}

#[test]
fn sidekick_artifact_cleanup_does_not_block_the_ask_drains_pass() {
    let executor = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();
    executor.block_on(async {
        let fixture = fixture();
        let runtime = &fixture.runtime;
        let now = now_ms();
        runtime
            .store
            .set_cadence_silence_loops_enabled(now)
            .unwrap();
        let directory = fixture.root.join("sidekick-traces");
        std::fs::create_dir(&directory).unwrap();
        let file = directory.join("old.json");
        std::fs::write(&file, "old").unwrap();
        set_trace_modified(&file, SystemTime::now() - TRACES.age * 2);

        // Park the sole blocking thread so the scanner cannot start until released.
        let (release, parked) = std::sync::mpsc::channel::<()>();
        let (ready, started) = tokio::sync::oneshot::channel();
        let blocker = tokio::task::spawn_blocking(move || {
            ready.send(()).unwrap();
            let _ = parked.recv();
        });
        started.await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), runtime.run_ask_silence_pass(now))
            .await
            .expect("ask drains must finish while cleanup is parked");
        assert!(file.is_file(), "the drains worker must not scan inline");

        drop(release);
        blocker.await.unwrap();
        tokio::time::timeout(
            Duration::from_secs(5),
            runtime.sidekick_artifact_sweep.wait_until_idle(),
        )
        .await
        .expect("the scheduled scan should finish after the latch opens");
        assert!(!file.exists(), "the queued blocking scan must run");
    });
}

#[test]
fn sidekick_trace_caps_caller_text_at_a_utf8_boundary_with_a_marker() {
    let fixture = fixture();
    let request = "é".repeat(9000);
    fixture
        .runtime
        .record_sidekick_trace("sk_long_request", &request, &json!({}));
    let trace: Value = serde_json::from_slice(
        &std::fs::read(fixture.root.join("sidekick-traces/sk_long_request.json")).unwrap(),
    )
    .unwrap();
    let text = trace["request"].as_str().unwrap();
    assert!(text.len() <= 16 * 1024);
    assert!(text.ends_with("\n[request truncated at 16 KiB]"));
    assert_eq!(trace["requestTruncated"], true);
    assert!(request.starts_with(text.split_once('\n').unwrap().0));
}

/// A finished request's answer, as the sidekick tool returned it.
fn outcome(answer: &str) -> String {
    answer.to_string()
}

/// Every frame the stream holds now.
async fn drain(
    fixture: &Fixture,
    stream: &mut tokio::sync::mpsc::UnboundedReceiver<CapturedSend>,
) -> Vec<CapturedSend> {
    fixture.tick().await;
    let mut frames = Vec::new();
    while let Ok(frame) = stream.try_recv() {
        frames.push(frame);
    }
    frames
}

/// Start a request, detach it, and record how it ended, the way the
/// `sidekick` tool does; then run the notice delivery twice (the
/// delivery the settlement spawns, plus a cadence pass) and return every frame
/// the calling session received.
async fn detach_and_finish(
    fixture: &Fixture,
    request_id: &str,
    result: DetachedResult<'_>,
) -> Vec<CapturedSend> {
    let mut stream = fixture.stream();
    let guard = fixture
        .runtime
        .sidekick_inflight_begin(request_id, &caller(SESSION))
        .unwrap()
        .expect("a request with a caller session is tracked");
    let reply = fixture.runtime.sidekick_detach(request_id, Some(SESSION));
    assert_eq!(reply["detached"], json!(true), "{reply}");
    let entry = guard.settle().expect("the request was still running");
    assert!(entry.detached);
    fixture
        .runtime
        .finish_detached_sidekick(request_id, &entry, result);
    let frame = tokio::time::timeout(Duration::from_secs(5), fixture.next_send(&mut stream))
        .await
        .unwrap()
        .unwrap();
    assert!(drain(fixture, &mut stream).await.is_empty());
    vec![frame]
}

#[tokio::test]
async fn a_request_that_answered_before_the_detach_stays_on_the_callers_stream() {
    let fixture = fixture();
    let guard = fixture
        .runtime
        .sidekick_inflight_begin("sk_raced", &caller(SESSION))
        .unwrap()
        .unwrap();
    let entry = guard.settle().unwrap();
    assert!(!entry.detached, "nobody detached it");
    let reply = fixture.runtime.sidekick_detach("sk_raced", Some(SESSION));
    assert_eq!(reply["detached"], json!(false));
    assert_eq!(reply["reason"], json!("not_running"));
    assert!(missing_item(&fixture.runtime, "sk_raced", SESSION));
}

#[tokio::test]
async fn only_the_session_that_started_a_request_can_detach_it() {
    let fixture = fixture();
    let _guard = fixture
        .runtime
        .sidekick_inflight_begin("sk_owned", &caller(SESSION))
        .unwrap()
        .unwrap();
    let reply = fixture
        .runtime
        .sidekick_detach("sk_owned", Some("ses_other"));
    assert_eq!(reply["reason"], json!("not_caller"));
    let reply = fixture.runtime.sidekick_detach("sk_owned", None);
    assert_eq!(reply["reason"], json!("no_caller_session"));
    assert!(fixture.runtime.sidekick_inflight.contains("sk_owned"));
    assert!(
        fixture
            .runtime
            .sidekick_inflight_begin("sk_owned", &caller(SESSION))
            .is_err(),
        "an id already running is refused"
    );
    assert!(
        fixture
            .runtime
            .sidekick_inflight_begin("sk_anonymous", &json!({}))
            .unwrap()
            .is_none(),
        "a request without a caller session has no one to deliver to"
    );
}

#[test]
fn checkout_writer_refuses_invalid_request_ids_and_symlinked_folders() {
    let dir = ScratchDir::new("sidekick-checkout-refusals");
    for bad in ["", "../escape", "has space", "a/b"] {
        assert!(
            crate::sidekick_answers::save(dir.path(), None, bad, "answer").is_err(),
            "{bad}"
        );
    }
    assert!(!dir.path().join(".cortexkit").exists());
    // A Unix directory symlink must not redirect the checkout's answer writes.
    #[cfg(unix)]
    {
        let outside = ScratchDir::new("sidekick-checkout-outside");
        std::os::unix::fs::symlink(outside.path(), dir.path().join(".cortexkit")).unwrap();
        assert!(crate::sidekick_answers::save(dir.path(), None, "sk_test", "answer").is_err());
        assert_eq!(std::fs::read_dir(outside.path()).unwrap().count(), 0);
    }
}

#[tokio::test]
async fn the_answer_directory_sits_beside_the_store() {
    let fixture = fixture();
    assert_eq!(
        fixture.runtime.sidekick_answer_directory(),
        fixture.root.join(SIDEKICK_ANSWER_DIRECTORY)
    );
}

/// A detached answer too long for its notice is kept in the data folder so
/// `work(show)` can reread it. The store clears the answer text a day after
/// delivery and deletes the request thirty days after it ended; the copy must
/// not outlive the request it belongs to.
#[tokio::test]
async fn a_data_folder_answer_copy_goes_once_its_request_is_pruned() {
    let fixture = fixture();
    let request = "sk_33333333333333333333333333333333";
    let answer = outcome(&"A long detached answer line.\n".repeat(200));
    detach_and_finish(&fixture, request, DetachedResult::WorkerAnswered(&answer)).await;
    let copy = fixture
        .runtime
        .sidekick_answer_directory()
        .join(format!("{request}.md"));
    assert!(copy.is_file(), "a long answer is kept for work(show)");

    let month = 31 * 24 * 60 * 60 * 1000;
    fixture
        .runtime
        .store
        .prune_awaited_work(now_ms() + month, 64)
        .unwrap();
    let shown = fixture
        .runtime
        .sidekick_result_status(request, request, Some(SESSION), true)
        .unwrap();
    assert_eq!(shown["kind"], "not_found", "the request is gone: {shown}");
    std::fs::File::options()
        .write(true)
        .open(&copy)
        .unwrap()
        .set_times(
            std::fs::FileTimes::new()
                .set_modified(std::time::SystemTime::now() - Duration::from_millis(month as u64)),
        )
        .unwrap();
    fixture.runtime.prune_sidekick_artifacts();
    tokio::time::timeout(
        Duration::from_secs(5),
        fixture.runtime.sidekick_artifact_sweep.wait_until_idle(),
    )
    .await
    .expect("the scheduled answer sweep should finish");
    assert!(
        !copy.exists(),
        "nothing can read {} any more, yet nothing deletes it",
        copy.display()
    );
}

/// The retention pass that deletes a request's row also deletes its copy.
#[tokio::test]
async fn pruning_a_request_removes_its_data_folder_answer_copy() {
    let fixture = fixture();
    let request = "sk_44444444444444444444444444444444";
    let answer = outcome(&"A long detached answer line.\n".repeat(200));
    detach_and_finish(&fixture, request, DetachedResult::WorkerAnswered(&answer)).await;
    let copy = fixture
        .runtime
        .sidekick_answer_directory()
        .join(format!("{request}.md"));
    assert!(copy.is_file());

    let day = 24 * 60 * 60 * 1000;
    fixture
        .runtime
        .prune_awaited_work_and_answer_copies(now_ms() + 2 * day, 64)
        .unwrap();
    assert!(
        copy.is_file(),
        "a request inside its retention keeps its copy"
    );
    fixture
        .runtime
        .prune_awaited_work_and_answer_copies(now_ms() + 31 * day, 64)
        .unwrap();
    let shown = fixture
        .runtime
        .sidekick_result_status(request, request, Some(SESSION), true)
        .unwrap();
    assert_eq!(shown["kind"], "not_found", "{shown}");
    assert!(!copy.exists(), "the copy goes with its request's row");
}

/// The orphan sweep removes only old copies whose request has no row: never a
/// copy whose row still exists, however old, and never a recent rowless one
/// (a foreground answer its caller is about to read).
#[tokio::test]
async fn the_answer_sweep_bounds_entry_work_resumes_and_keeps_linked_copies() {
    let fixture = fixture();
    let request = "sk_55555555555555555555555555555555";
    let answer = outcome(&"A long detached answer line.\n".repeat(200));
    detach_and_finish(&fixture, request, DetachedResult::WorkerAnswered(&answer)).await;
    let directory = fixture.runtime.sidekick_answer_directory();
    let file_now = SystemTime::now();
    let age = |path: &Path| set_trace_modified(path, file_now - ANSWERS.age * 2);
    let with_row = directory.join(format!("{request}.md"));
    let recent_orphan = directory.join("sk_77777777777777777777777777777777.md");
    std::fs::write(&recent_orphan, "recent").unwrap();
    for i in 0..ENTRIES_PER_BATCH + 8 {
        std::fs::write(directory.join(format!("orphan_{i}.md")), "recent").unwrap();
    }
    #[cfg(unix)]
    let link = {
        let target = fixture.root.join("old-answer.md");
        std::fs::write(&target, "keep").unwrap();
        age(&target);
        let link = directory.join("link.md");
        std::os::unix::fs::symlink(target, &link).unwrap();
        link
    };
    // Choose old orphans from beyond the first batch in the filesystem's order.
    let order: Vec<_> = std::fs::read_dir(&directory)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    let old_orphans: Vec<_> = order
        .iter()
        .skip(ENTRIES_PER_BATCH)
        .filter(|path| {
            path.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("orphan_")
        })
        .take(2)
        .collect();
    assert_eq!(old_orphans.len(), 2);
    age(&with_row);
    for path in &old_orphans {
        age(path);
    }

    let store = &fixture.runtime.store;
    let now = Instant::now();
    let mut sweep = DirectorySweep::default();
    let (removed, work) = sweep.prune_answers(store, &directory, now, file_now);
    assert_eq!(removed, 0);
    assert_eq!(work.examined, ENTRIES_PER_BATCH);
    assert_eq!(work.stats, ENTRIES_PER_BATCH);
    let (removed, work) = sweep.prune_answers(store, &directory, now, file_now);
    assert_eq!(removed, old_orphans.len());
    assert_eq!(work.examined, order.len() - ENTRIES_PER_BATCH);
    assert_eq!(work.stats, work.examined);
    assert!(
        with_row.is_file(),
        "a copy whose row exists is never removed"
    );
    assert!(old_orphans.iter().all(|path| !path.exists()));
    assert!(recent_orphan.is_file());
    #[cfg(unix)]
    assert!(std::fs::symlink_metadata(link).unwrap().is_symlink());

    // A row pruned without its copy (a crash between the two) leaves an orphan.
    store
        .prune_awaited_work(now_ms() + 31 * 24 * 60 * 60 * 1000, 64)
        .unwrap();
    let now = now + SWEEP_INTERVAL;
    let removed = sweep.prune_answers(store, &directory, now, file_now).0
        + sweep.prune_answers(store, &directory, now, file_now).0;
    assert_eq!(removed, 1);
    assert!(!with_row.exists());
    assert!(recent_orphan.is_file());
}

#[tokio::test]
async fn notice_before_wait_returns_a_pointer_and_show_can_reread_the_answer() {
    let fixture = fixture();
    let request = "sk_11111111111111111111111111111111";
    let answer = outcome("The answer from the detached gather.");
    detach_and_finish(&fixture, request, DetachedResult::WorkerAnswered(&answer)).await;
    for id in [
        "wi_sk_11111111111111111111111111111111",
        "sk_11111111111111111111111111111111",
    ] {
        let visible = fixture
            .runtime
            .sidekick_wait_status(request, id, Some(SESSION))
            .unwrap();
        assert_eq!(visible["id"], id);
        let pointer = visible["task"]["researchResult"].as_str().unwrap();
        let time = owned_item(&fixture.runtime, request, SESSION)
            .delivered_at_ms
            .unwrap();
        assert!(
            pointer.contains(&format!("already delivered as notice (at {time}")),
            "{pointer}"
        );
        assert!(
            pointer.contains(&format!("work(action=\"show\", id=\"{id}\")")),
            "{pointer}"
        );
        assert!(!pointer.contains("The answer from the detached gather."));
        let shown = fixture
            .runtime
            .sidekick_result_status(request, id, Some(SESSION), true)
            .unwrap();
        assert!(shown["task"]["researchResult"]
            .as_str()
            .unwrap()
            .contains("The answer from the detached gather."));
        assert_eq!(
            fixture
                .runtime
                .sidekick_wait_status(request, id, Some("other-session"))
                .unwrap()["kind"],
            "forbidden"
        );
    }
    assert_eq!(
        fixture
            .runtime
            .sidekick_wait_status(request, "wi_sk_11111111111111111111111111111111", None)
            .unwrap()["kind"],
        "forbidden"
    );
}

#[tokio::test]
async fn sidekick_show_returns_the_whole_saved_answer_after_notice_delivery() {
    let fixture = fixture();
    let text = format!(
        "{}\nEND OF THE ANSWER",
        "large answer ".repeat(SIDEKICK_MAX_INLINE_TOKENS)
    );
    let answer = outcome(&text);
    let frames = detach_and_finish(
        &fixture,
        "sk_large_wait",
        DetachedResult::WorkerAnswered(&answer),
    )
    .await;
    let saved = fixture
        .runtime
        .sidekick_answer_directory()
        .join("sk_large_wait.md");
    assert_eq!(std::fs::read(&saved).unwrap(), answer.as_bytes());
    assert_eq!(frames.len(), 1);
    assert!(frames[0].text.contains(saved.to_str().unwrap()));
    assert!(!frames[0].text.contains("read filePath="));
    let visible = fixture
        .runtime
        .sidekick_result_status("sk_large_wait", "wi_sk_large_wait", Some(SESSION), true)
        .unwrap();
    assert_eq!(visible["task"]["researchResult"], answer);
}

async fn verify_large_work_answer_pages(show: bool) {
    let fixture = fixture();
    let request = "sk_paged_answer";
    let id = "wi_sk_paged_answer";
    let body = (0..6_000)
        .map(|n| format!("line {n}: quoted \"évidence\" 文\n"))
        .collect::<String>();
    let answer = outcome(&body);
    if show {
        detach_and_finish(&fixture, request, DetachedResult::WorkerAnswered(&answer)).await;
    } else {
        record_answer(&fixture, request, &body);
    }
    let mut offset = 0;
    let mut joined = String::new();
    let mut pages = 0;
    loop {
        let visible = fixture
            .runtime
            .sidekick_result_status(request, id, Some(SESSION), show || pages > 0)
            .unwrap();
        let input = json!({"task_ids":[id], "visible":[visible], "offset":offset, "timeout_ms":0, "wait_started_at_ms":100, "now_ms":100});
        let rendered = crate::work_output_render::render_wait(&input).unwrap();
        let text = rendered["rendered_text"].as_str().unwrap();
        assert!(text.len() <= crate::tool_result_pages::MAX_MODEL_VISIBLE_BYTES);
        let page: Value = serde_json::from_str(text.rsplit_once('\n').unwrap().1).unwrap();
        assert_eq!(page["offset"], joined.len());
        let path = Path::new(page["source"]["path"].as_str().unwrap());
        let saved = if path.is_absolute() {
            path.to_path_buf()
        } else {
            fixture.root.join(path)
        };
        assert_eq!(std::fs::read_to_string(saved).unwrap(), answer);
        joined.push_str(page["text"].as_str().unwrap());
        pages += 1;
        if page["next"].is_null() {
            break;
        }
        assert_eq!(page["next"]["action"], "show");
        assert_eq!(page["next"]["id"], id);
        offset = page["next"]["offset"].as_u64().unwrap();
    }
    assert!(pages > 1);
    assert_eq!(joined, answer);
}

#[tokio::test]
async fn work_wait_oversized_sidekick_answer_pages_losslessly() {
    verify_large_work_answer_pages(false).await;
}

#[tokio::test]
async fn work_show_oversized_sidekick_answer_pages_losslessly() {
    verify_large_work_answer_pages(true).await;
}

#[test]
fn work_wait_oversized_aggregate_uses_existing_saved_answer_path() {
    let fixture = fixture();
    let request = "sk_medium_answer";
    record_answer(&fixture, request, &"medium answer line\n".repeat(2_500));
    let visible = fixture
        .runtime
        .sidekick_result_status(request, request, Some(SESSION), true)
        .unwrap();
    assert!(
        visible["task"]["researchResult"].as_str().unwrap().len()
            < crate::tool_result_pages::PAGE_BYTES
    );
    let input = json!({"task_ids":[request],"visible":[visible],"result_count":2,"result_frame_bytes":40,"timeout_ms":0,"wait_started_at_ms":100,"now_ms":100});
    let rendered = crate::work_output_render::render_wait(&input).unwrap();
    let text = rendered["rendered_text"].as_str().unwrap();
    let page: Value = serde_json::from_str(text.rsplit_once('\n').unwrap().1).unwrap();
    let path = page["source"]["path"].as_str().unwrap();
    assert!(Path::new(path).is_absolute());
    assert_eq!(
        std::fs::read_to_string(path).unwrap(),
        visible["task"]["researchResult"].as_str().unwrap()
    );
}

#[tokio::test]
async fn an_oversized_answer_is_delivered_whole_if_the_checkout_write_fails() {
    let fixture = fixture();
    std::fs::write(fixture.root.join(".cortexkit"), "not a directory").unwrap();
    let answer = "large answer ".repeat(SIDEKICK_MAX_INLINE_TOKENS);
    let rendered = inline_or_saved_answer_in_checkout(
        "sk_failed_large",
        &answer,
        &fixture.root.join("compatibility"),
        Some(&crate::sidekick_answers::Checkout {
            path: fixture.root.clone(),
            prune: None,
        }),
    );
    assert_eq!(
        rendered,
        format!("{answer}\n\nFull answer file couldn't be written.")
    );
}

#[tokio::test]
async fn launch_then_cancel_stops_the_live_part_and_wait_show_report_its_caller() {
    let fixture = fixture();
    let request_id = "sk_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let handle = "wi_sk_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let guard = fixture
        .runtime
        .sidekick_inflight_begin(request_id, &caller(SESSION))
        .unwrap()
        .unwrap();
    let mut cancellation = guard.cancellation();
    assert!(matches!(
        fixture.runtime.sidekick_detach(request_id, Some(SESSION))["detached"],
        Value::Bool(true)
    ));

    let (stopped, stopped_rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        if cancellation.changed().await.is_ok() && *cancellation.borrow() {
            let _ = stopped.send(());
        }
    });
    let refused = fixture
        .runtime
        .cancel_detached_sidekick(request_id, handle, Some("different-session"))
        .unwrap_err();
    assert_eq!(refused.code, "forbidden");

    let cancelled = fixture
        .runtime
        .cancel_detached_sidekick(request_id, handle, Some(SESSION))
        .unwrap();
    assert_eq!(cancelled["state"], "cancelled");
    assert_eq!(cancelled["cancelledBy"], SESSION);
    tokio::time::timeout(std::time::Duration::from_secs(1), stopped_rx)
        .await
        .unwrap()
        .unwrap();

    for show in [false, true] {
        let status = fixture
            .runtime
            .sidekick_result_status(request_id, handle, Some(SESSION), show)
            .unwrap();
        assert_eq!(status["task"]["status"], "cancelled");
        assert!(status["task"]["researchResult"].is_null());
    }
    drop(guard);
}

#[test]
fn sidekick_work_handle_resolver_accepts_the_wait_show_spellings() {
    let hex = "cccccccccccccccccccccccccccccccc";
    assert_eq!(
        sidekick_request_id_from_work_handle(&format!("wi_sk_{hex}")),
        Some(format!("sk_{hex}")),
    );
    assert_eq!(
        sidekick_request_id_from_work_handle(&format!("sk_{hex}")),
        Some(format!("sk_{hex}")),
    );
    assert_eq!(
        sidekick_request_id_from_work_handle(hex),
        Some(format!("sk_{hex}")),
    );
    assert_eq!(
        sidekick_request_id_from_work_handle("wi_sk_bg_worker"),
        None
    );
    let worker_uuid = "00000000-0000-4000-8000-000000000119";
    assert_eq!(
        sidekick_request_id_from_work_handle(&format!("sk_worker_{worker_uuid}")),
        Some(format!("sk_worker_{worker_uuid}")),
    );
    assert_eq!(
        sidekick_request_id_from_work_handle(&format!("wi_sk_worker_{worker_uuid}")),
        Some(format!("sk_worker_{worker_uuid}")),
    );
}

fn owned_item(
    runtime: &ManagerRuntime,
    key: &str,
    session: &str,
) -> prefrontal_core_store::awaited_work::sidekick::SidekickItem {
    match runtime
        .store
        .read_sidekick_item(key, session, None)
        .unwrap()
        .0
    {
        SidekickRead::Owned(item) => item,
        _ => panic!("expected {session} to own {key}"),
    }
}

fn missing_item(runtime: &ManagerRuntime, key: &str, session: &str) -> bool {
    matches!(
        runtime
            .store
            .read_sidekick_item(key, session, None)
            .unwrap()
            .0,
        SidekickRead::Missing
    )
}

fn record_answer(fixture: &Fixture, request: &str, text: &str) {
    let store = &fixture.runtime.store;
    store
        .open_sidekick_item(request, SESSION, None, now_ms())
        .unwrap()
        .unwrap();
    let answer = outcome(text);
    let (summary, show_more, rest_not_kept) = sidekick_completion(
        request,
        DetachedResult::WorkerAnswered(&answer),
        None,
        &fixture.runtime.sidekick_answer_directory(),
        &AnswerTarget::default(),
    );
    assert!(store
        .finish_sidekick_item(&summary, show_more, rest_not_kept, now_ms())
        .unwrap()
        .unwrap());
}

struct DropNotice(Option<tokio::sync::oneshot::Sender<()>>);
impl Drop for DropNotice {
    fn drop(&mut self) {
        if let Some(tx) = self.0.take() {
            let _ = tx.send(());
        }
    }
}

#[test]
fn timed_out_sidekick_status_is_terminal_for_work_wait() {
    let id = "sk_worker_00000000-0000-4000-8000-000000000119";
    let visible = json!({
        "id": id,
        "kind": "visible",
        "source": "research",
        "task": {
            "id": id,
            "agent": "sidekick",
            "researchRequest": true,
            "status": "timed_out",
            "researchResult": "Research exceeded its deadline.",
        }
    });
    let state = crate::work_output_render::state_after(&json!({
        "task_ids": [id],
        "visible": [visible],
        "timeout_ms": 10,
        "wait_started_at_ms": 100,
        "now_ms": 100,
    }))
    .unwrap();
    assert_eq!(state["decision"], "terminal");
    assert_eq!(state["cursors"][0]["status"], "timed_out");
    assert_eq!(state["cursors"][0]["terminal"], true);
}

// ---- The core-served sidekick tool: foreground wait, pending and delivery ----

/// An engine that waits for `finish`, reporting its cancellation watch on
/// `watch_out` so a test can tell whether the call was cancelled.
fn held_engine(
    answer: &'static str,
) -> (
    Arc<dyn SidekickEngine>,
    tokio::sync::oneshot::Sender<()>,
    tokio::sync::oneshot::Receiver<tokio::sync::watch::Receiver<bool>>,
) {
    let (finish, finished) = tokio::sync::oneshot::channel::<()>();
    let (watch_tx, watch_rx) = tokio::sync::oneshot::channel();
    let hooks = Mutex::new(Some((finished, watch_tx)));
    let engine = engine(move |call: SidekickCall| {
        let (finished, watch_tx) = hooks.lock().unwrap().take().unwrap();
        async move {
            let _ = watch_tx.send(call.cancellation.clone());
            let _ = finished.await;
            completed(answer)
        }
    });
    (engine, finish, watch_rx)
}

fn is_head_request_id(id: &str) -> bool {
    id.strip_prefix("sk_").is_some_and(|hex| {
        hex.len() == 32
            && hex
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    })
}

fn is_worker_request_id(id: &str) -> bool {
    id.strip_prefix("sk_worker_").is_some_and(|uuid| {
        uuid.len() == 36
            && uuid.bytes().enumerate().all(|(index, byte)| match index {
                8 | 13 | 18 | 23 => byte == b'-',
                _ => byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte),
            })
    })
}

async fn settled_state(runtime: &ManagerRuntime, request_id: &str, session: &str) -> ItemState {
    for _ in 0..200 {
        let row = owned_item(runtime, request_id, session);
        if row.state != ItemState::Open {
            return row.state;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("request {request_id} never settled")
}

#[tokio::test(start_paused = true)]
async fn a_head_call_past_the_foreground_wait_replies_pending_and_work_wait_reaches_the_answer() {
    // Without an inbox scheduler pass, the owning head can claim the answer inline.
    let fixture = fixture();
    let runtime = fixture.runtime.clone();
    let (engine, finish, watch) = held_engine("the rendered answer");
    let started = tokio::time::Instant::now();
    let reply = runtime
        .serve_sidekick_tool_with(
            engine,
            FOREGROUND_WAIT,
            json!({"tasks": [{"explore": "Where is the retry policy?"}]}),
            head(SESSION),
            std::future::pending(),
        )
        .await;
    assert!(started.elapsed() >= FOREGROUND_WAIT);
    let SidekickToolReply::Pending { text, handle } = reply else {
        panic!("{reply:?}")
    };
    let id = handle["requestId"].as_str().unwrap().to_string();
    assert!(is_head_request_id(&id), "{id}");
    assert_eq!(
        text.lines().next().unwrap(),
        format!("Sidekick is still working on this as {id}. Its answer arrives by itself as a notice; to wait for it now, pass that id to work(action=\"wait\").")
    );
    // The stand-in engine reports no progress, so the reply carries no task
    // line; the handle still lists the task for programs.
    assert_eq!(text.lines().count(), 1, "{text}");
    assert_eq!(handle["tasks"][0]["state"], "running");
    assert_eq!(owned_item(&runtime, &id, SESSION).state, ItemState::Open);
    let watch = watch.await.unwrap();
    assert!(!*watch.borrow(), "pending must not cancel the work");
    let running = runtime
        .sidekick_wait_status(&id, &id, Some(SESSION))
        .unwrap();
    assert_eq!(running["task"]["status"], "running");

    finish.send(()).unwrap();
    assert_eq!(settled_state(&runtime, &id, SESSION).await, ItemState::Done);
    let waited = runtime
        .sidekick_wait_status(&id, &id, Some(SESSION))
        .unwrap();
    assert_eq!(waited["task"]["status"], "completed");
    assert!(
        waited["task"]["researchResult"]
            .as_str()
            .unwrap()
            .contains("the rendered answer"),
        "{waited}"
    );
    assert_eq!(
        runtime
            .sidekick_wait_status(&id, &id, Some("another-session"))
            .unwrap()["kind"],
        "forbidden"
    );
}

#[tokio::test(start_paused = true)]
async fn a_worker_call_replies_pending_before_brocas_dispatch_floor_without_cancelling_the_work() {
    let fixture = fixture();
    seed_broca_worker(&fixture, "bg_floor", "broca-worker", "running");
    let runtime = fixture.runtime.clone();
    let (engine, _finish, watch) = held_engine("unused");
    let started = tokio::time::Instant::now();
    let reply = runtime
        .serve_sidekick_tool_with(
            engine,
            FOREGROUND_WAIT,
            json!({"tasks": [{"map": "Map the transport"}]}),
            worker("broca-worker"),
            std::future::pending(),
        )
        .await;
    let elapsed = started.elapsed();
    assert!(elapsed < std::time::Duration::from_secs(120), "{elapsed:?}");
    let SidekickToolReply::Pending { handle, .. } = reply else {
        panic!("{reply:?}")
    };
    let id = handle["requestId"].as_str().unwrap();
    assert!(is_worker_request_id(id), "{id}");
    assert_eq!(
        sidekick_request_id_from_work_handle(id).as_deref(),
        Some(id)
    );
    assert_eq!(
        owned_item(&runtime, id, "broca-worker").state,
        ItemState::Open
    );
    assert!(!*watch.await.unwrap().borrow());
}

#[tokio::test(start_paused = true)]
async fn a_call_finishing_inside_the_foreground_wait_replies_inline_and_writes_no_row() {
    for caller in [head("head-session"), worker("broca-worker")] {
        let runtime = super::super::tests::runtime();
        let reply = runtime
            .serve_sidekick_tool_with(
                engine(|_| async {
                    tokio::time::sleep(std::time::Duration::from_secs(30)).await;
                    completed("inline answer")
                }),
                FOREGROUND_WAIT,
                json!({"tasks": [{"explore": "Read src/lib.rs"}]}),
                caller,
                std::future::pending(),
            )
            .await;
        assert_eq!(reply, SidekickToolReply::Completed("inline answer".into()));
        assert!(runtime
            .store
            .sidekick_items_to_recover()
            .unwrap()
            .is_empty());
    }
}

#[tokio::test]
async fn direct_sidekick_oversized_answer_returns_a_bounded_page_and_saved_file() {
    let fixture = fixture();
    let answer = "line of quoted \"évidence\" 文\n".repeat(10_000);
    let generated = answer.clone();
    let reply = fixture
        .runtime
        .serve_sidekick_tool_with(
            engine(move |_| {
                let answer = generated.clone();
                async move { completed(&answer) }
            }),
            FOREGROUND_WAIT,
            json!({"tasks":[{"explore":"Read src/lib.rs"}]}),
            head(SESSION),
            std::future::pending(),
        )
        .await;
    let result = reply.to_tool_result();
    assert_eq!(result["isError"], false);
    let text = result["content"][0]["text"].as_str().unwrap();
    assert!(text.len() <= crate::tool_result_pages::MAX_MODEL_VISIBLE_BYTES);
    // The reply is readable text, not the page object: the answer's first part,
    // the more-remains line, then the arguments naming the saved file.
    assert!(serde_json::from_str::<Value>(text).is_err(), "{text}");
    let (first, rest) = text
        .split_once(&format!("\n{}\n", crate::tool_result_pages::MORE_NOTICE))
        .unwrap();
    assert!(answer.starts_with(first));
    assert!(first.len() < answer.len());
    let next: Value = serde_json::from_str(rest).unwrap();
    let path = next["read_saved_path"].as_str().unwrap();
    assert!(path.starts_with(".cortexkit/sidekick-answers/"));
    assert_eq!(
        std::fs::read_to_string(fixture.root.join(path)).unwrap(),
        answer
    );
}

#[tokio::test(start_paused = true)]
async fn a_pending_head_answer_arrives_once_as_a_notice_naming_its_id() {
    let fixture = fixture();
    let mut stream = fixture.stream();
    let (engine, finish, _watch) = held_engine("late answer");
    let reply = fixture
        .runtime
        .serve_sidekick_tool_with(
            engine,
            FOREGROUND_WAIT,
            json!({"tasks": [{"review": "staged"}]}),
            head(SESSION),
            std::future::pending(),
        )
        .await;
    let SidekickToolReply::Pending { handle, .. } = reply else {
        panic!("{reply:?}")
    };
    let id = handle["requestId"].as_str().unwrap().to_string();
    assert!(drain(&fixture, &mut stream).await.is_empty());
    finish.send(()).unwrap();
    let frame = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        fixture.next_send(&mut stream),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(frame
        .text
        .contains("Update on module work you are waiting on."));
    assert!(frame.text.contains(&id));
    assert!(frame.text.contains("late answer"));

    assert!(
        drain(&fixture, &mut stream).await.is_empty(),
        "one delivery per request"
    );
}

#[tokio::test]
async fn short_background_sidekick_notice_names_the_existing_answer_file() {
    let fixture = fixture();
    let mut stream = fixture.stream();
    let mut caller = head(SESSION);
    caller.checkout = Some(fixture.root.clone());
    let answer = "Short answer, reported in full.";
    let reply = fixture
        .runtime
        .serve_sidekick_tool_with(
            engine(move |_| async move { completed(answer) }),
            FOREGROUND_WAIT,
            json!({"background": true, "tasks": [{"explore": "read"}]}),
            caller,
            std::future::pending(),
        )
        .await;
    let SidekickToolReply::Pending { handle, .. } = reply else {
        panic!("{reply:?}")
    };
    let id = handle["requestId"].as_str().unwrap();
    let notice = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        fixture.next_send(&mut stream),
    )
    .await
    .unwrap()
    .unwrap();
    let relative = format!(".cortexkit/sidekick-answers/{id}.md");
    assert!(notice.text.contains(answer));
    assert!(notice.text.contains(&relative), "{}", notice.text);
    assert_eq!(
        std::fs::read_to_string(fixture.root.join(&relative)).unwrap(),
        answer
    );
    let shown = fixture
        .runtime
        .sidekick_result_status(id, id, Some(SESSION), true)
        .unwrap();
    assert_eq!(shown["task"]["status"], "completed");
    assert_eq!(shown["task"]["researchResult"], answer);
    assert_eq!(shown["task"]["researchResultPath"], relative);
}

#[tokio::test]
async fn incomplete_sidekick_delivery_retains_other_lanes_without_reporting_success() {
    use crate::sidekick::lanes::{LaneReport, TaskResult};
    let fixture = fixture();
    let mut stream = fixture.stream();
    let good = "Evidence from an answered lane.";
    let cut = "The provider's stream ended before the reply finished.";
    let mut failed = TaskResult::failed("provider_stream_cut", cut);
    failed.report.incomplete_reply = Some("provider_stream_cut".into());
    let text = format!(
        "Incomplete answer (provider_stream_cut): a reply was cut off before it finished. \
         Treat what follows as partial and ask again for what is missing.\n\n{good}\n\n{cut}"
    );
    let outcome = LeadOutcome::Partial {
        text: text.clone(),
        report: LaneReport {
            lanes: vec![TaskResult::answered(good), failed],
            full_map_answer: None,
        },
    };
    let (_, reply) = foreground_reply(&fixture, head(SESSION), outcome.clone()).await;
    let result = reply.to_tool_result();
    assert_eq!(result["isError"], true);
    assert!(result["content"][0]["text"]
        .as_str()
        .unwrap()
        .contains(&text));

    let reply = fixture
        .runtime
        .serve_sidekick_tool_with(
            engine(move |_| {
                let outcome = outcome.clone();
                async move { outcome }
            }),
            FOREGROUND_WAIT,
            json!({"background": true, "tasks": [{"explore": "one"}, {"explore": "two"}]}),
            head(SESSION),
            std::future::pending(),
        )
        .await;
    let SidekickToolReply::Pending { handle, .. } = reply else {
        panic!("{reply:?}")
    };
    let id = handle["requestId"].as_str().unwrap();
    let notice = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        fixture.next_send(&mut stream),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(notice.text.contains(&text), "{}", notice.text);
    let shown = fixture
        .runtime
        .sidekick_result_status(id, id, Some(SESSION), true)
        .unwrap();
    assert_eq!(shown["task"]["status"], "error");
    assert_eq!(shown["task"]["researchResult"], text);
}

#[tokio::test]
async fn background_worker_sidekick_notice_and_work_results_never_name_the_data_copy() {
    use cortexkit_role_agent_inbox::post::Content;
    use prefrontal_core_store::inbox::InboxTarget;

    for checkout_writable in [true, false] {
        let fixture = fixture();
        let session = "worker-background-answer";
        let checkout = seed_worker_checkout(&fixture, session);
        if !checkout_writable {
            std::fs::write(checkout.join(".cortexkit"), "not a directory").unwrap();
        }
        let answer = "background evidence 文\n".repeat(10_000);
        let generated = answer.clone();
        let reply = fixture
            .runtime
            .serve_sidekick_tool_with(
                engine(move |_| {
                    let result = completed(&generated);
                    async move { result }
                }),
                FOREGROUND_WAIT,
                json!({"background": true, "tasks": [{"explore": "read"}]}),
                worker(session),
                std::future::pending(),
            )
            .await;
        let SidekickToolReply::Pending { text, handle } = reply else {
            panic!("expected a background request, got {reply:?}");
        };
        let id = handle["requestId"].as_str().unwrap();
        let relative = format!(".cortexkit/sidekick-answers/{id}.md");
        let data_directory = fixture.runtime.sidekick_answer_directory();
        let data_path = data_directory.to_str().unwrap();
        assert!(!text.contains(data_path));
        assert_eq!(
            settled_state(&fixture.runtime, id, session).await,
            ItemState::Done
        );
        assert_eq!(
            std::fs::read_to_string(data_directory.join(format!("{id}.md"))).unwrap(),
            answer
        );

        fixture.runtime.inbox.prepare_worker_work(now_ms()).unwrap();
        let pending = fixture
            .runtime
            .store
            .inbox_pending_items(&InboxTarget::Worker(WORKER_WITH_CHECKOUT.into()))
            .unwrap();
        let notice = pending
            .iter()
            .find(|item| item.family == "awaited_work_result")
            .unwrap();
        let Content::Text(content) = &notice.notice.content else {
            panic!("expected an awaited-work result with text");
        };
        assert!(content.text.contains("background evidence"));
        assert!(!serde_json::to_string(&notice.notice)
            .unwrap()
            .contains(data_path));
        if checkout_writable {
            assert!(content.text.contains(&relative));
            assert_eq!(
                std::fs::read_to_string(checkout.join(&relative)).unwrap(),
                answer
            );
        } else {
            assert!(!content.text.contains(&relative));
            assert!(content
                .text
                .contains(&format!("work(action=\"show\", id=\"{id}\")")));
        }

        for show in [true, false] {
            let visible = fixture
                .runtime
                .sidekick_result_status(id, id, Some(session), show)
                .unwrap();
            assert_eq!(visible["task"]["researchResult"], answer);
            let expected_path =
                serde_json::to_value(checkout_writable.then_some(&relative)).unwrap();
            assert_eq!(visible["task"]["researchResultPath"], expected_path);
            let rendered = crate::work_output_render::render_wait(&json!({
                "task_ids":[id], "visible":[visible], "timeout_ms":0, "wait_started_at_ms":100, "now_ms":100
            })).unwrap();
            let rendered = rendered["rendered_text"].as_str().unwrap();
            assert!(!rendered.contains(data_path));
            let page: Value = serde_json::from_str(rendered.rsplit_once('\n').unwrap().1).unwrap();
            assert_eq!(page["source"]["path"], expected_path);
            assert_eq!(page["next"]["action"], "show");
        }
    }
}

#[tokio::test]
async fn a_yielded_sidekick_answer_still_arrives_once_as_the_usual_notice() {
    let fixture = fixture();
    let mut stream = fixture.stream();
    let (engine, finish, watch) = held_engine("answer after person steer");
    let (yield_now, yielding) = tokio::sync::oneshot::channel();
    let serving = tokio::spawn({
        let runtime = fixture.runtime.clone();
        async move {
            runtime
                .serve_sidekick_tool_with_yield(
                    engine,
                    FOREGROUND_WAIT,
                    json!({"tasks":[{"review":"staged"}]}),
                    head(SESSION),
                    std::future::pending(),
                    async {
                        let _ = yielding.await;
                    },
                )
                .await
        }
    });
    let cancelled = watch.await.unwrap();
    yield_now.send(()).unwrap();
    let SidekickToolReply::Pending { handle, text } = serving.await.unwrap() else {
        panic!("yield must hand back a running request");
    };
    let id = handle["requestId"].as_str().unwrap();
    assert!(text.contains(id));
    assert!(!*cancelled.borrow());
    finish.send(()).unwrap();
    let frame = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        fixture.next_send(&mut stream),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(frame
        .text
        .contains("Update on module work you are waiting on."));
    assert!(frame.text.contains(id));
    assert!(frame.text.contains("answer after person steer"));

    assert!(drain(&fixture, &mut stream).await.is_empty());
}

#[tokio::test(start_paused = true)]
async fn work_cancel_of_a_pending_call_stops_its_work_and_no_notice_follows() {
    let fixture = fixture();
    let mut stream = fixture.stream();
    let (dropped, dropped_rx) = tokio::sync::oneshot::channel();
    let dropped = Mutex::new(Some(dropped));
    let reply = fixture
        .runtime
        .serve_sidekick_tool_with(
            engine(move |_| {
                let dropped = dropped.lock().unwrap().take().unwrap();
                async move {
                    let _drop_notice = DropNotice(Some(dropped));
                    std::future::pending::<LeadOutcome>().await
                }
            }),
            FOREGROUND_WAIT,
            json!({"tasks": [{"review": "HEAD~1..HEAD"}]}),
            head(SESSION),
            std::future::pending(),
        )
        .await;
    let SidekickToolReply::Pending { handle, .. } = reply else {
        panic!("{reply:?}")
    };
    let id = handle["requestId"].as_str().unwrap();
    let cancelled = fixture
        .runtime
        .cancel_detached_sidekick(id, id, Some(SESSION))
        .unwrap();
    assert_eq!(cancelled["state"], "cancelled");
    tokio::time::timeout(std::time::Duration::from_secs(5), dropped_rx)
        .await
        .unwrap()
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_secs(1)).await;

    assert!(
        drain(&fixture, &mut stream).await.is_empty(),
        "no notice after a cancel"
    );
    assert_eq!(
        owned_item(&fixture.runtime, id, SESSION).state,
        ItemState::Cancelled
    );
}

#[tokio::test]
async fn a_wire_cancel_of_the_tool_call_fires_the_calls_cancellation_watch() {
    let runtime = super::super::tests::runtime();
    let (engine, _finish, watch) = held_engine("unused");
    let (cancel, cancelled) = tokio::sync::oneshot::channel::<()>();
    let call = {
        let runtime = Arc::clone(&runtime);
        tokio::spawn(async move {
            runtime
                .serve_sidekick_tool_with(
                    engine,
                    FOREGROUND_WAIT,
                    json!({"tasks": [{"explore": "Read src/lib.rs"}]}),
                    head("head-session"),
                    async move {
                        let _ = cancelled.await;
                    },
                )
                .await
        })
    };
    let mut watch = watch.await.unwrap();
    assert!(!*watch.borrow());
    cancel.send(()).unwrap();
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        watch.wait_for(|cancelled| *cancelled),
    )
    .await
    .unwrap()
    .unwrap();
    let reply = call.await.unwrap();
    assert!(
        matches!(&reply, SidekickToolReply::Error(text) if text.contains("cancelled")),
        "{reply:?}"
    );
    assert!(runtime
        .store
        .sidekick_items_to_recover()
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn completion_and_detach_race_under_one_lock_so_exactly_one_delivery_path_wins() {
    let fixture = fixture();
    // Completion first: the detach finds nothing running and writes no row,
    // so the answer can only go back inline.
    let guard = fixture
        .runtime
        .sidekick_inflight_begin_call("sk_settled_first", SESSION, Some("pi"), None)
        .unwrap();
    assert!(!guard.settle().unwrap().detached);
    let reply = fixture
        .runtime
        .sidekick_detach("sk_settled_first", Some(SESSION));
    assert_eq!(reply["reason"], "not_running");
    assert!(missing_item(&fixture.runtime, "sk_settled_first", SESSION));
    // Detach first: the settlement sees `detached` and owns the notice.
    let guard = fixture
        .runtime
        .sidekick_inflight_begin_call("sk_detached_first", SESSION, Some("pi"), None)
        .unwrap();
    assert_eq!(
        fixture
            .runtime
            .sidekick_detach("sk_detached_first", Some(SESSION))["detached"],
        true
    );
    assert!(guard.settle().unwrap().detached);
}

#[tokio::test(start_paused = true)]
async fn an_answer_landing_exactly_at_the_foreground_wait_is_delivered_once() {
    let fixture = fixture();
    let mut stream = fixture.stream();
    let reply = fixture
        .runtime
        .serve_sidekick_tool_with(
            engine(|_| async {
                tokio::time::sleep(FOREGROUND_WAIT).await;
                completed("raced answer")
            }),
            FOREGROUND_WAIT,
            json!({"tasks": [{"explore": "Read src/lib.rs"}]}),
            head(SESSION),
            std::future::pending(),
        )
        .await;
    match reply {
        SidekickToolReply::Completed(text) => {
            let path = text
                .strip_prefix("raced answer\n\nFull answer saved at ")
                .unwrap();
            assert_eq!(
                std::fs::read(fixture.root.join(path)).unwrap(),
                b"raced answer"
            );
            assert!(fixture
                .runtime
                .store
                .sidekick_items_to_recover()
                .unwrap()
                .is_empty());

            assert!(drain(&fixture, &mut stream).await.is_empty());
        }
        SidekickToolReply::Pending { handle, .. } => {
            let frame = tokio::time::timeout(
                std::time::Duration::from_secs(5),
                fixture.next_send(&mut stream),
            )
            .await
            .unwrap()
            .unwrap();
            assert!(frame.text.contains(handle["requestId"].as_str().unwrap()));

            assert!(drain(&fixture, &mut stream).await.is_empty());
        }
        SidekickToolReply::Error(error) => panic!("{error}"),
        SidekickToolReply::Refused { text, .. } => panic!("sidekick was refused: {text}"),
        SidekickToolReply::Module { .. } => panic!("a worker cannot receive a module reply"),
    }
}

/// A Broca worker's dispatch, under Broca's call key and the model's tool call id.
fn keyed_worker(session: &str, call_key: &str) -> SidekickToolCaller {
    SidekickToolCaller {
        worker_call: Some(super::super::sidekick_tool::WorkerCallIdentity {
            call_key: call_key.into(),
            tool_call_id: Some(format!("tool-{call_key}")),
        }),
        ..worker(session)
    }
}

#[tokio::test(start_paused = true)]
async fn worker_sidekick_reports_a_foreground_reply_that_could_not_be_stored() {
    let fixture = fixture();
    seed_broca_worker(&fixture, "bg_unstored_reply", "broca-worker", "running");
    rusqlite::Connection::open(fixture.root.join("store.sqlite"))
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER refuse_reply BEFORE UPDATE OF reply_json ON worker_tool_call
            BEGIN SELECT RAISE(ABORT, 'reply refused'); END;",
        )
        .unwrap();
    let reply = fixture
        .runtime
        .serve_sidekick_tool_with(
            engine(|_| async { completed("the unavailable answer") }),
            FOREGROUND_WAIT,
            json!({"tasks":[{"explore":"Read src/lib.rs"}]}),
            keyed_worker("broca-worker", "lineage:unstored"),
            std::future::pending(),
        )
        .await;
    assert_eq!(reply, SidekickToolReply::Error("The answer came, but this computer couldn't store it, so it's lost. Ask again if you still need it.".into()));
}

#[tokio::test]
async fn worker_sidekick_repeat_waits_for_inflight_and_foreground_publication() {
    use super::super::sidekick_tool::WorkerSidekickRepeat::{Reply, Wait};

    let fixture = fixture();
    let rt = &fixture.runtime;
    let session = "broca-worker";
    seed_broca_worker(&fixture, "bg_repeated_dispatch", session, "running");
    for (request, key) in [
        ("sk_worker_starting", "start"),
        ("sk_worker_finishing", "finish"),
    ] {
        let publishing = rt.sidekick_inflight.track_worker_call(request);
        rt.store
            .admit_worker_tool_call(session, key, Some(key), "sidekick", request, now_ms())
            .unwrap();
        let stale = rt
            .store
            .worker_tool_call_by_tool_call_id(session, key)
            .unwrap()
            .unwrap();
        if key == "finish" {
            rt.sidekick_inflight
                .begin(request, session, None, None)
                .unwrap();
            rt.sidekick_inflight.settle(request).unwrap();
        }
        let Wait(mut ready) = rt.repeat_worker_sidekick_call(&stale).unwrap() else {
            panic!("a live dispatch without an attachable request must not report a restart");
        };
        if key == "start" {
            rt.sidekick_inflight
                .begin(request, session, None, None)
                .unwrap();
            ready.changed().await.unwrap();
            let Reply(SidekickToolReply::Pending { handle, .. }) =
                rt.repeat_worker_sidekick_call(&stale).unwrap()
            else {
                panic!("the repeat can detach the original request once it is ready");
            };
            assert_eq!(handle["requestId"], request);
        } else {
            let expected = SidekickToolReply::Completed("finished once".into());
            rt.store
                .settle_worker_tool_call(session, key, &expected.to_record().to_string(), now_ms())
                .unwrap();
            drop(publishing);
            assert!(ready.changed().await.is_err());
            let Reply(actual) = rt.repeat_worker_sidekick_call(&stale).unwrap() else {
                panic!("a settled receipt has the foreground reply");
            };
            assert_eq!(actual, expected);
        }
    }
}

/// A repeat of a dispatch core already admitted (the same call key) gets the first
/// dispatch's outcome back, the request id of research still running or the reply the
/// first one got, and never starts the research a second time.
#[tokio::test(start_paused = true)]
async fn a_repeated_worker_dispatch_returns_the_first_outcome_without_a_second_sidekick() {
    let fixture = fixture();
    seed_broca_worker(&fixture, "bg_repeated_dispatch", "broca-worker", "running");
    let runtime = fixture.runtime.clone();
    let runs = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counting = |runs: Arc<std::sync::atomic::AtomicUsize>, wait_secs: u64| {
        engine(move |_| {
            runs.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            async move {
                tokio::time::sleep(std::time::Duration::from_secs(wait_secs)).await;
                completed("the answer")
            }
        })
    };

    // Still running when the first reply goes out: both dispatches name one request.
    let mut ids = Vec::new();
    for _ in 0..2 {
        let reply = runtime
            .serve_sidekick_tool_with(
                counting(Arc::clone(&runs), 600),
                std::time::Duration::from_secs(1),
                json!({"tasks": [{"map": "Map the transport"}]}),
                keyed_worker("broca-worker", "lineage:436"),
                std::future::pending(),
            )
            .await;
        let SidekickToolReply::Pending { text, handle } = reply else {
            panic!("{reply:?}")
        };
        ids.push((handle["requestId"].as_str().unwrap().to_string(), text));
    }
    assert_eq!(
        ids[0], ids[1],
        "the repeat names the first request in the same words"
    );
    assert!(ids[0].1.contains(&ids[0].0), "{:?}", ids[0]);
    let ids: Vec<String> = ids.into_iter().map(|(id, _)| id).collect();
    assert_eq!(
        runs.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "one sidekick ran"
    );
    let record = runtime
        .store
        .worker_tool_call_by_tool_call_id("broca-worker", "tool-lineage:436")
        .unwrap()
        .expect("the admitted call is recorded");
    assert_eq!(record.request_id, ids[0]);
    assert_eq!(record.tool, "sidekick");

    // Answered in the foreground: the repeat gets that same answer.
    let mut replies = Vec::new();
    for _ in 0..2 {
        replies.push(
            runtime
                .serve_sidekick_tool_with(
                    counting(Arc::clone(&runs), 1),
                    FOREGROUND_WAIT,
                    json!({"tasks": [{"explore": "Read src/lib.rs"}]}),
                    keyed_worker("broca-worker", "lineage:500"),
                    std::future::pending(),
                )
                .await,
        );
    }
    assert_eq!(
        replies[0],
        SidekickToolReply::Completed("the answer".into())
    );
    assert_eq!(replies[1], replies[0]);
    assert_eq!(
        runs.load(std::sync::atomic::Ordering::SeqCst),
        2,
        "the repeat started nothing"
    );

    // A different call key is a different call.
    let reply = runtime
        .serve_sidekick_tool_with(
            counting(Arc::clone(&runs), 1),
            FOREGROUND_WAIT,
            json!({"tasks": [{"explore": "Read src/lib.rs"}]}),
            keyed_worker("broca-worker", "lineage:501"),
            std::future::pending(),
        )
        .await;
    assert_eq!(reply, SidekickToolReply::Completed("the answer".into()));
    assert_eq!(runs.load(std::sync::atomic::Ordering::SeqCst), 3);
}

/// A runner that reconnects can repeat a call while the first one still waits.
/// The repeat moves the research to the background, so the first call has to hand
/// back the same request, whether the research ends before or after it does.
#[tokio::test(start_paused = true)]
async fn a_repeat_of_a_waiting_worker_dispatch_hands_both_calls_the_same_request() {
    let fixture = fixture();
    seed_broca_worker(
        &fixture,
        "bg_overlapping_dispatch",
        "broca-worker",
        "running",
    );
    let runs = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let reader = engine({
        let (runs, started, release) = (runs.clone(), started.clone(), release.clone());
        move |_| {
            runs.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            started.notify_one();
            let release = release.clone();
            async move {
                release.notified().await;
                completed("the answer")
            }
        }
    });
    let dispatch = |call_key: &'static str| {
        let (runtime, reader) = (fixture.runtime.clone(), reader.clone());
        tokio::spawn(async move {
            runtime
                .serve_sidekick_tool_with(
                    reader,
                    FOREGROUND_WAIT,
                    json!({"tasks": [{"explore": "Read src/lib.rs"}]}),
                    keyed_worker("broca-worker", call_key),
                    std::future::pending(),
                )
                .await
        })
    };
    let request = |reply: SidekickToolReply| {
        let SidekickToolReply::Pending { handle, .. } = reply else {
            panic!("{reply:?}")
        };
        handle["requestId"].as_str().unwrap().to_string()
    };

    for (round, (call_key, ends_first)) in [("lineage:700", true), ("lineage:701", false)]
        .into_iter()
        .enumerate()
    {
        let began = tokio::time::Instant::now();
        let first = dispatch(call_key);
        started.notified().await;
        let id = request(dispatch(call_key).await.unwrap());
        if ends_first {
            release.notify_one();
        }
        assert_eq!(request(first.await.unwrap()), id);
        assert!(
            began.elapsed() < FOREGROUND_WAIT,
            "the first call hands back when the repeat does, not at its deadline"
        );
        if !ends_first {
            release.notify_one();
        }
        assert_eq!(
            settled_state(&fixture.runtime, &id, "broca-worker").await,
            ItemState::Done
        );
        // No error was kept for the first call, so a third dispatch still names the request.
        assert_eq!(request(dispatch(call_key).await.unwrap()), id);
        assert_eq!(
            runs.load(std::sync::atomic::Ordering::SeqCst),
            round + 1,
            "each call ran one sidekick"
        );
    }
}

fn set_sidekick_root_registry(fixture: &Fixture, root: Option<&Path>) {
    use crate::projects_consumer::{EnumeratedProject, ProjectsEnumerateResult};
    let registry = crate::manager_runtime::tests::FakeProjectsConsumer::default();
    let projects = root
        .into_iter()
        .map(|root| {
            let root = root.to_str().unwrap().to_owned();
            let record = crate::task_lifecycle::launch_admission::tests::fixture_root_record(
                root.clone(),
                true,
            );
            EnumeratedProject {
                rootless: false,
                project_id: "caller".into(),
                name: "caller".into(),
                workspace_id: Some("workspace".into()),
                roots: vec![root],
                root_records: Some(vec![record]),
                implicit: false,
                ref_kind: "registered".into(),
                device_fingerprint: None,
                last_route_activity_ms: None,
            }
        })
        .collect();
    *registry.enumerate_result.lock().unwrap() = Ok(ProjectsEnumerateResult {
        projects,
        workspaces: Vec::new(),
        generation: 1,
    });
    fixture
        .runtime
        .core_ctx
        .projects_consumer
        .store(Arc::new(registry));
}

fn assert_no_awaited_work_rows(fixture: &Fixture) {
    let conn = rusqlite::Connection::open(fixture.root.join("store.sqlite")).unwrap();
    let rows: i64 = conn
        .query_row("SELECT count(*) FROM awaited_work", [], |row| row.get(0))
        .unwrap();
    assert_eq!(rows, 0);
}

#[tokio::test]
async fn background_bad_sidekick_roots_are_refused_without_a_handle_row_or_wake() {
    let fixture = fixture();
    let mut stream = fixture.stream();
    set_sidekick_root_registry(&fixture, None);
    let mut caller = head(SESSION);
    caller.directory = fixture.root.clone();
    let (engine, _finish, _watch) = held_engine("must not run");
    let reply = fixture
        .runtime
        .serve_sidekick_tool_with(
            engine,
            FOREGROUND_WAIT,
            json!({
                "background": true,
                "tasks": vec![json!({"explore": "Read src/lib.rs", "root": fixture.root}); 6],
            }),
            caller,
            std::future::pending(),
        )
        .await;
    let result = reply.to_tool_result();
    assert_eq!(result["errorCode"], "root_not_checkout", "{result}");
    assert_eq!(result["isError"], true);
    assert!(result.get("structuredContent").is_none());
    let text = result["content"][0]["text"].as_str().unwrap();
    assert_eq!(text.matches("Refused (root_not_checkout):").count(), 1);
    assert!(text.contains("1-6"), "{text}");
    assert!(text.contains("isn't a git checkout"), "{text}");

    assert_no_awaited_work_rows(&fixture);
    assert!(drain(&fixture, &mut stream).await.is_empty());
}

#[tokio::test]
async fn foreground_bad_sidekick_root_is_refused_without_a_handle_row_or_wake() {
    let fixture = fixture();
    let mut stream = fixture.stream();
    set_sidekick_root_registry(&fixture, None);
    let mut caller = head(SESSION);
    caller.directory = fixture.root.clone();
    let result = fixture
        .runtime
        .serve_sidekick_tool_with(
            engine(|_| async { panic!("a refused call must not start its engine") }),
            FOREGROUND_WAIT,
            json!({"tasks": [{"map": "Read src/lib.rs", "root": fixture.root}]}),
            caller,
            std::future::pending(),
        )
        .await
        .to_tool_result();
    assert_eq!(result["errorCode"], "root_not_checkout", "{result}");
    assert_eq!(result["isError"], true);
    assert!(result.get("structuredContent").is_none());
    assert_no_awaited_work_rows(&fixture);
    assert!(drain(&fixture, &mut stream).await.is_empty());
}

#[tokio::test]
async fn one_bad_sidekick_root_refuses_the_whole_mixed_call() {
    let fixture = fixture();
    let checkout = fixture.root.join("checkout");
    std::fs::create_dir(&checkout).unwrap();
    assert!(prefrontal_process::native_git_command()
        .args(["init", "-q"])
        .current_dir(&checkout)
        .status()
        .unwrap()
        .success());
    set_sidekick_root_registry(&fixture, Some(&checkout));
    let mut caller = head(SESSION);
    caller.directory = checkout.clone();
    let result = fixture
        .runtime
        .serve_sidekick_tool_with(
            engine(|_| async { panic!("even a valid task must not start in a refused call") }),
            FOREGROUND_WAIT,
            json!({"tasks": [
                {"map": "Good explicit root", "root": checkout},
                {"explore": "Bad explicit root", "root": fixture.root},
                {"review": "uncommitted"},
            ]}),
            caller,
            std::future::pending(),
        )
        .await
        .to_tool_result();
    assert_eq!(result["errorCode"], "root_not_checkout", "{result}");
    assert_eq!(result["isError"], true);
    let text = result["content"][0]["text"].as_str().unwrap();
    assert!(text.contains("2: Refused (root_not_checkout)"), "{text}");
    assert_eq!(text.matches("Refused (").count(), 1, "{text}");
    assert_no_awaited_work_rows(&fixture);
}

#[tokio::test]
async fn call_level_refusals_precede_the_engine_and_write_no_answers() {
    let fixture = fixture();
    let old_text = crate::sidekick::lanes::REQUEST_FORM_REMOVED;
    // The refusal must give an old-schema caller a call that works as written.
    let example = old_text.rsplit("Example: ").next().unwrap();
    let example: serde_json::Value = serde_json::from_str(example).unwrap();
    assert_eq!(example, json!({"tasks": [{"review": "uncommitted"}]}));
    let mut cases = vec![
        (json!({"request": "old"}), "request_form_removed"),
        (
            json!({"request": null, "tasks": [{"map": "valid"}]}),
            "request_form_removed",
        ),
        (json!({"request": 42, "tasks": []}), "request_form_removed"),
        (json!({"tasks": []}), "invalid_tasks"),
        (
            json!({"tasks": vec![json!({"map": "x"}); 7]}),
            "invalid_tasks",
        ),
    ];
    for bad in [
        json!({"review": ""}),
        json!({"map": " "}),
        json!({"explore": "\n"}),
        json!({"map": "x", "review": "staged"}),
        json!({"map": "x", "other": true}),
        json!({"review": "staged", "files": []}),
        json!({"review": "staged", "files": [""]}),
        json!({"review": "staged", "files": ["/absolute"]}),
        json!({"review": "staged", "files": "src"}),
        json!({"map": "x", "root": ""}),
        json!({"explore": "x", "root": "relative"}),
    ] {
        cases.push((
            json!({"tasks": [{"map": "valid earlier task"}, bad]}),
            "invalid_tasks",
        ));
    }
    #[cfg(windows)]
    for bad in [
        json!({"review": "staged", "files": [r"\rooted"]}),
        json!({"review": "staged", "files": ["C:drive-relative"]}),
        json!({"explore": "x", "root": "/absolute"}),
    ] {
        cases.push((
            json!({"tasks": [{"map": "valid earlier task"}, bad]}),
            "invalid_tasks",
        ));
    }
    for (args, code) in cases {
        let mut caller = worker(SESSION);
        caller.directory = fixture.root.clone();
        let reply = fixture
            .runtime
            .serve_sidekick_tool_with(
                engine(|_| async {
                    panic!("a refused call must not route, capture or start a session")
                }),
                FOREGROUND_WAIT,
                args,
                caller,
                std::future::pending(),
            )
            .await;
        let result = reply.to_tool_result();
        assert_eq!(result["errorCode"], code, "{result}");
        assert_eq!(result["isError"], true);
        if code == "request_form_removed" {
            assert_eq!(result["content"][0]["text"], old_text);
        }
    }
    let mut directories = vec![PathBuf::from("/")];
    if let Some(home) = std::env::var_os("HOME") {
        directories.push(home.into());
    }
    for directory in directories {
        let mut caller = worker(SESSION);
        caller.directory = directory;
        let reply = fixture
            .runtime
            .serve_sidekick_tool_with(
                engine(|_| async { panic!("wide callers must not start tasks") }),
                FOREGROUND_WAIT,
                json!({"tasks": [{"map": "x"}]}),
                caller,
                std::future::pending(),
            )
            .await;
        assert_eq!(
            reply.to_tool_result()["errorCode"],
            "caller_directory_too_wide"
        );
    }
    assert!(!fixture.root.join(".cortexkit/sidekick-answers").exists());
    assert!(fixture
        .runtime
        .store
        .sidekick_items_to_recover()
        .unwrap()
        .is_empty());
}

struct LaneCancellationBackend {
    barrier: tokio::sync::Barrier,
    finished: Arc<tokio::sync::Notify>,
    closed: Arc<(std::sync::atomic::AtomicUsize, tokio::sync::Notify)>,
}
struct LaneSessionDrop {
    first: bool,
    finished: Arc<tokio::sync::Notify>,
    closed: Arc<(std::sync::atomic::AtomicUsize, tokio::sync::Notify)>,
}
impl Drop for LaneSessionDrop {
    fn drop(&mut self) {
        self.closed
            .0
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.closed.1.notify_one();
        if self.first {
            self.finished.notify_one();
        }
    }
}
#[async_trait::async_trait]
impl crate::sidekick::lanes::LaneBackend for LaneCancellationBackend {
    async fn select_route(
        &self,
        _: crate::sidekick::lanes::Slot,
        _: Vec<String>,
    ) -> Result<crate::sidekick::lanes::RouteChoice, String> {
        unreachable!()
    }
    async fn open_session(
        &self,
        _: crate::sidekick::lanes::SessionSpec,
    ) -> Result<Box<dyn crate::sidekick::lanes::LaneSession>, crate::sidekick::lanes::StageError>
    {
        unreachable!()
    }
    async fn reads(&self, _: usize) -> Vec<crate::sidekick::lanes::SourceRead> {
        Vec::new()
    }
    async fn run_task(
        &self,
        context: crate::sidekick::lanes::TaskContext,
    ) -> crate::sidekick::lanes::TaskResult {
        let _session = LaneSessionDrop {
            first: context.position == 1,
            finished: self.finished.clone(),
            closed: self.closed.clone(),
        };
        self.barrier.wait().await;
        if context.position == 1 {
            crate::sidekick::lanes::TaskResult::answered("finished")
        } else {
            std::future::pending().await
        }
    }
}

#[tokio::test]
async fn wire_cancel_after_one_lane_finishes_stops_both_sessions_and_delivers_no_answer() {
    let fixture = fixture();
    let finished = Arc::new(tokio::sync::Notify::new());
    let closed = Arc::new((
        std::sync::atomic::AtomicUsize::new(0),
        tokio::sync::Notify::new(),
    ));
    let backend = Arc::new(LaneCancellationBackend {
        barrier: tokio::sync::Barrier::new(2),
        finished: finished.clone(),
        closed: closed.clone(),
    });
    let task_engine = engine(move |call| {
        let backend = backend.clone();
        async move {
            crate::sidekick::lanes::run_lanes(
                backend.as_ref(),
                call.request,
                super::super::sidekick_lanes_runtime::LEAD_LIMITS,
            )
            .await
        }
    });
    let mut caller = worker(SESSION);
    caller.directory = fixture.root.clone();
    let reply = fixture
        .runtime
        .serve_sidekick_tool_with(
            task_engine,
            FOREGROUND_WAIT,
            json!({"tasks": [{"map": "finishes"}, {"explore": "stalls"}]}),
            caller,
            async move { finished.notified().await },
        )
        .await;
    assert_eq!(
        reply,
        SidekickToolReply::Error("sidekick was cancelled: its tool call was cancelled".into())
    );
    assert_eq!(reply.to_tool_result()["isError"], true);
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while closed.0.load(std::sync::atomic::Ordering::SeqCst) != 2 {
            closed.1.notified().await;
        }
    })
    .await
    .expect("every task session must be dropped after wire cancellation");
    assert!(!fixture.root.join(".cortexkit/sidekick-answers").exists());
}

#[tokio::test]
async fn mixed_and_unanswered_lane_results_deliver_in_both_modes_with_status_precedence() {
    use crate::sidekick::lanes::{LaneReport, TaskResult};
    for background in [false, true] {
        for (lanes, expected_status) in [
            (
                vec![
                    TaskResult::answered("map answer"),
                    TaskResult::refused("review_target_unresolved", "missing"),
                    TaskResult::failed("routes_exhausted", "no routes"),
                ],
                "answered",
            ),
            (
                vec![
                    TaskResult::failed("routes_exhausted", "none"),
                    TaskResult::refused("review_target_unresolved", "missing"),
                    TaskResult::failed("routes_exhausted", "none"),
                ],
                "failed",
            ),
        ] {
            let fixture = fixture();
            let mut stream = fixture.stream();
            let text = format!(
                "## 1. map\n\n{}\n\n## 2. review\n\n{}\n\n## 3. explore\n\n{}",
                lanes[0].text, lanes[1].text, lanes[2].text
            );
            let full_text = text.clone();
            let agent = format!("head-{SESSION}");
            let work_agent = agent.clone();
            let request_id = Arc::new(Mutex::new(None));
            let seen_request = request_id.clone();
            let store = fixture.runtime.store.clone();
            let result_engine = engine(move |call| {
                *seen_request.lock().unwrap() = Some(call.request_id.clone());
                store
                    .record_agent_sidekick_work(&call.request_id, &work_agent, "lanes", now_ms())
                    .unwrap();
                let text = text.clone();
                let lanes = lanes.clone();
                async move {
                    LeadOutcome::Partial {
                        text,
                        report: LaneReport {
                            lanes,
                            full_map_answer: None,
                        },
                    }
                }
            });
            let reply = fixture.runtime.serve_sidekick_tool_with(result_engine, FOREGROUND_WAIT,
                json!({"tasks": [{"map": "map"}, {"review": "staged"}, {"explore": "explore"}], "background": background}),
                head(SESSION), std::future::pending(),
            ).await;
            assert_eq!(reply.to_tool_result()["isError"], false);
            if background {
                assert!(matches!(reply, SidekickToolReply::Pending { .. }));
                let frame =
                    tokio::time::timeout(Duration::from_secs(5), fixture.next_send(&mut stream))
                        .await
                        .unwrap()
                        .unwrap();
                let state = if expected_status == "answered" {
                    "done"
                } else {
                    "failed"
                };
                assert!(frame
                    .text
                    .contains("Update on module work you are waiting on."));
                assert!(
                    frame.text.lines().any(|line| line == state),
                    "{}",
                    frame.text
                );
                assert!(frame.text.contains(&full_text));
            } else {
                let id = request_id.lock().unwrap().clone().unwrap();
                assert_eq!(
                    reply,
                    SidekickToolReply::Completed(format!(
                        "{full_text}\n\nFull answer saved at .cortexkit/sidekick-answers/{id}.md"
                    ))
                );
            }
            let rows = fixture
                .runtime
                .store
                .agent_details_work(&agent, None, 10)
                .unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].status, expected_status);
        }
    }
}

#[tokio::test]
async fn setup_error_is_failed_and_has_no_combined_answer_file() {
    let fixture = fixture();
    let agent = format!("head-{SESSION}");
    let work_agent = agent.clone();
    let store = fixture.runtime.store.clone();
    let reply = fixture
        .runtime
        .serve_sidekick_tool_with(
            engine(move |call| {
                store
                    .record_agent_sidekick_work(&call.request_id, &work_agent, "lanes", now_ms())
                    .unwrap();
                async move {
                    LeadOutcome::Error {
                        cause: "backend not ready".into(),
                        report: Default::default(),
                    }
                }
            }),
            FOREGROUND_WAIT,
            json!({"tasks": [{"explore": "question"}]}),
            head(SESSION),
            std::future::pending(),
        )
        .await;
    assert_eq!(reply, SidekickToolReply::Error("backend not ready".into()));
    assert_eq!(
        fixture
            .runtime
            .store
            .agent_details_work(&agent, None, 10)
            .unwrap()[0]
            .status,
        "failed"
    );
    assert!(!fixture.root.join(".cortexkit/sidekick-answers").exists());
}

// ---- Restart-resume: shutdown interrupts, boot reruns under the same id ----

#[test]
fn the_shutdown_line_counts_interrupted_sidekick_requests() {
    use crate::shutdown::ExitReport;
    let report = ExitReport {
        requests: vec![],
        blocking_work_left: false,
        sidekick_interrupted: 2,
    };
    let line = report.line("the daemon connection ended");
    assert!(line.contains("2 sidekick request(s) interrupted"), "{line}");
    assert!(!line.contains("abandoned: nothing"), "{line}");
}

#[test]
fn integration_comparison_pruning_removes_only_old_reports() {
    use super::artifact_retention::INTEGRATION_COMPARISONS;

    let scratch = ScratchDir::new("integration-comparison-prune");
    let directory = scratch.path().join("integration-comparisons");
    std::fs::create_dir(&directory).unwrap();
    let now = SystemTime::now();
    let old_time = now - INTEGRATION_COMPARISONS.age - Duration::from_secs(1);

    // Report files are named {delivery}-{merged}-{compared}.json; the sweep
    // keys on the extension, the way the trace sweep does.
    let old = directory.join(format!(
        "{}-{}-{}.json",
        "a".repeat(40),
        "b".repeat(40),
        "c".repeat(40)
    ));
    std::fs::write(&old, "{}").unwrap();
    set_trace_modified(&old, old_time);
    let recent = directory.join(format!(
        "{}-{}-{}.json",
        "d".repeat(40),
        "e".repeat(40),
        "f".repeat(40)
    ));
    std::fs::write(&recent, "{}").unwrap();

    // A foreign file and a nested report are never touched, however old: the
    // sweep owns only regular .json files directly in the folder.
    let foreign = directory.join("keep.txt");
    std::fs::write(&foreign, "not a report").unwrap();
    set_trace_modified(&foreign, old_time);
    let nested_directory = directory.join("nested");
    std::fs::create_dir(&nested_directory).unwrap();
    let nested = nested_directory.join("old.json");
    std::fs::write(&nested, "nested").unwrap();
    set_trace_modified(&nested, old_time);

    let (removed, bytes, work) =
        DirectorySweep::default().prune_integration_comparisons(&directory, Instant::now(), now);

    assert_eq!(removed, 1);
    assert_eq!(bytes, 2);
    assert_eq!(work.examined, 4);
    assert_eq!(work.stats, 2);
    assert!(!old.exists());
    assert!(recent.exists());
    assert!(foreign.exists());
    assert!(nested.exists());
}

// A Unix symlink in the comparisons directory must not be pruned or followed.
#[cfg(unix)]
#[test]
fn integration_comparison_pruning_skips_symlinks() {
    use super::artifact_retention::INTEGRATION_COMPARISONS;

    let scratch = ScratchDir::new("integration-comparison-prune-symlink");
    let directory = scratch.path().join("integration-comparisons");
    std::fs::create_dir(&directory).unwrap();
    let now = SystemTime::now();
    let target = scratch.path().join("outside.json");
    std::fs::write(&target, "target").unwrap();
    set_trace_modified(
        &target,
        now - INTEGRATION_COMPARISONS.age - Duration::from_secs(1),
    );
    let link = directory.join("linked.json");
    std::os::unix::fs::symlink(&target, &link).unwrap();

    let (removed, bytes, _) =
        DirectorySweep::default().prune_integration_comparisons(&directory, Instant::now(), now);

    assert_eq!((removed, bytes), (0, 0));
    assert!(std::fs::symlink_metadata(&link)
        .unwrap()
        .file_type()
        .is_symlink());
    assert!(target.exists());
}

#[test]
fn integration_comparison_pruning_limits_each_pass_to_200_files() {
    use super::artifact_retention::INTEGRATION_COMPARISONS;

    let scratch = ScratchDir::new("integration-comparison-prune-limit");
    let directory = scratch.path().join("integration-comparisons");
    std::fs::create_dir(&directory).unwrap();
    let now = SystemTime::now();
    let old_time = now - INTEGRATION_COMPARISONS.age - Duration::from_secs(1);
    for index in 0..=INTEGRATION_COMPARISONS.max_candidates {
        let path = directory.join(format!("{index}.json"));
        std::fs::write(&path, "old").unwrap();
        set_trace_modified(&path, old_time);
    }

    let mut sweep = DirectorySweep::default();
    let monotonic_now = Instant::now();
    let (removed, _, work) = sweep.prune_integration_comparisons(&directory, monotonic_now, now);
    assert_eq!(removed, INTEGRATION_COMPARISONS.max_candidates);
    assert_eq!(work.stats, INTEGRATION_COMPARISONS.max_candidates);
    assert_eq!(std::fs::read_dir(&directory).unwrap().count(), 1);
    let (removed, _, work) = sweep.prune_integration_comparisons(
        &directory,
        monotonic_now + Duration::from_secs(1),
        now,
    );
    assert_eq!(removed, 1);
    assert_eq!(work.examined, 1);
    assert_eq!(std::fs::read_dir(&directory).unwrap().count(), 0);
}

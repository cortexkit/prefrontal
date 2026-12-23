use std::future::pending;

use super::*;
use crate::manager_runtime::sidekick_tool::{
    review_inputs::decode_recovery, SidekickCallerKind, SidekickToolCaller, SidekickToolReply,
};

fn review_fixture(primary: &LaneRepo) -> (Arc<ManagerRuntime>, SidekickToolCaller) {
    let event = sidekick_event_runner(Duration::ZERO, Duration::ZERO, r#"{"flags":[]}"#);
    *event.description.lock().unwrap() = plans_description();
    let manager = routed_manager(&event, Arc::new(BackendRouting::default()));
    let session = "review-pin-head";
    manager.prepare_pi_runner_head_for_tests(session, &primary.root());
    manager
        .shared_projects_consumer()
        .store(Arc::new(LaneProjects(vec![(
            primary.root(),
            "review-pin-project",
            "workspace",
        )])));
    let caller = SidekickToolCaller {
        attribution_project_id: None,
        kind: SidekickCallerKind::Head,
        session: session.into(),
        harness: "pi".into(),
        directory: primary.root(),
        checkout: Some(primary.root()),
        call_key: None,
        worker_call: None,
    };
    (manager, caller)
}

fn commit_prose(repo: &LaneRepo, prose: &str) -> String {
    repo.write("a.rs", &format!("/// {prose}\nfn a() {{}}\n"));
    repo.git(&["commit", "-qam", prose]);
    repo.git(&["rev-parse", "HEAD"])
}

fn assert_reviewed_range(text: &str, root: &Path, base: &str, tip: &str) {
    assert!(
        text.contains(&format!(
        "Comment review of HEAD~1..HEAD ({}..{}) in {}: Reviewed 1 of 1 commits, nothing flagged.",
        &base[..9], &tip[..9], root.display()
    )),
        "{text}"
    );
    assert!(text.contains(&format!("Reviewed: commit {tip}")), "{text}");
}

#[tokio::test]
async fn review_pins_follow_detached_head_advanced_between_calls() {
    let primary = LaneRepo::new("base");
    let linked = primary.worktree("topic");
    linked.git(&["checkout", "--detach"]);
    let base = linked.git(&["rev-parse", "HEAD"]);
    let first = commit_prose(&linked, "Prose from the first detached commit.");
    commit_prose(&primary, "Unrelated prose from the caller's checkout.");
    let (manager, caller) = review_fixture(&primary);
    let args = json!({"tasks":[{"review":"HEAD~1..HEAD", "root":linked.root()}]});

    let reply = manager
        .serve_sidekick_tool(args.clone(), caller.clone(), pending())
        .await;
    let SidekickToolReply::Completed(text) = reply else {
        panic!("{reply:?}")
    };
    assert_reviewed_range(&text, &linked.root(), &base, &first);

    let second = commit_prose(&linked, "Prose from the second detached commit.");
    let reply = manager.serve_sidekick_tool(args, caller, pending()).await;
    let SidekickToolReply::Completed(text) = reply else {
        panic!("{reply:?}")
    };
    assert_reviewed_range(&text, &linked.root(), &first, &second);
}

struct ReviewAfterHeadMoves {
    manager: Arc<ManagerRuntime>,
    linked: LaneRepo,
    next: String,
    finished: Mutex<Option<tokio::sync::oneshot::Sender<LeadOutcome>>>,
}

#[async_trait]
impl SidekickEngine for ReviewAfterHeadMoves {
    async fn run(&self, mut call: SidekickCall) -> LeadOutcome {
        let record = self
            .manager
            .store
            .sidekick_items_to_recover()
            .unwrap()
            .into_iter()
            .find(|row| row.key == call.request_id)
            .expect("the request is durable before execution starts");
        // The same persisted inputs are used if the detached call has to resume.
        let (tasks, reviews) = decode_recovery(record.request_json.as_deref().unwrap()).unwrap();
        assert_eq!(tasks, call.request.tasks);
        assert_eq!(reviews, call.review_inputs);
        call.review_inputs = reviews;
        self.linked.git(&["reset", "--hard", &self.next]);
        assert_eq!(self.linked.git(&["rev-parse", "HEAD"]), self.next);

        let engine = LanesEngine::for_test(self.manager.clone(), LEAD_LIMITS, Vec::new());
        let outcome = engine.run(call).await;
        self.finished
            .lock()
            .unwrap()
            .take()
            .unwrap()
            .send(outcome.clone())
            .unwrap();
        outcome
    }
}

#[tokio::test]
async fn review_pins_survive_detach_and_head_move_before_execution() {
    let primary = LaneRepo::new("base");
    let linked = primary.worktree("topic");
    linked.git(&["checkout", "--detach"]);
    let base = linked.git(&["rev-parse", "HEAD"]);
    let requested = commit_prose(&linked, "Prose at request admission.");
    let next = commit_prose(&linked, "Prose after request admission.");
    linked.git(&["reset", "--hard", &requested]);
    let root = linked.root();
    let (manager, caller) = review_fixture(&primary);
    let (send, receive) = tokio::sync::oneshot::channel();
    let engine = Arc::new(ReviewAfterHeadMoves {
        manager: manager.clone(),
        linked,
        next: next.clone(),
        finished: Mutex::new(Some(send)),
    });
    let reply = manager
        .serve_sidekick_tool_with(
            engine,
            Duration::from_secs(5),
            json!({"background":true, "tasks":[{"review":"HEAD~1..HEAD", "root":root}]}),
            caller,
            pending(),
        )
        .await;
    assert!(
        matches!(reply, SidekickToolReply::Pending { .. }),
        "{reply:?}"
    );
    let outcome = tokio::time::timeout(Duration::from_secs(10), receive)
        .await
        .unwrap()
        .unwrap();
    assert_reviewed_range(outcome.text(), &root, &base, &requested);
    assert!(!outcome.text().contains(&next[..9]), "{}", outcome.text());
}

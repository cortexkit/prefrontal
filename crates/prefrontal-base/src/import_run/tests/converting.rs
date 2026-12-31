use std::sync::atomic::{AtomicBool, AtomicUsize};

use prefrontal_core_store::import_run::{ImportChange, ImportConverting, ImportMessageProgress};
use tokio::sync::{mpsc, Semaphore};

use super::*;

fn running(progress: Option<Value>, retry_after_ms: u64) -> Option<OwnerOutcome> {
    Some(OwnerOutcome::Retry {
        code: "running".into(),
        retry_after: Some(Duration::from_millis(retry_after_ms)),
        progress,
    })
}

fn counts(done: u64, total: u64) -> Option<ImportMessageProgress> {
    Some(ImportMessageProgress {
        done_messages: done,
        all_messages: total,
    })
}

/// Parks before every `Prepare` reply until the test releases one permit. While
/// parked at poll `i`, outcomes `0..i` are processed and stored and outcome `i`
/// has not been produced yet.
struct GatedPrepareOwners {
    inner: Arc<OwnersFake>,
    script: Box<dyn Fn(usize) -> Option<OwnerOutcome> + Send + Sync>,
    polls: AtomicUsize,
    entered: mpsc::UnboundedSender<usize>,
    gate: Arc<Semaphore>,
}

#[async_trait::async_trait]
impl Owners for GatedPrepareOwners {
    async fn call(&self, req: OwnerRequest<'_>) -> OwnerOutcome {
        if req.call != OwnerCall::Prepare {
            return self.inner.call(req).await;
        }
        let index = self.polls.fetch_add(1, Ordering::SeqCst);
        let _ = self.entered.send(index);
        self.gate
            .acquire()
            .await
            .expect("prepare gate closed")
            .forget();
        match (self.script)(index) {
            Some(outcome) => outcome,
            None => self.inner.call(req).await,
        }
    }

    async fn discard(&self, prepare_id: &str) -> OwnerOutcome {
        self.inner.discard(prepare_id).await
    }
}

struct GatedRun {
    handle: tokio::task::JoinHandle<Result<(), prefrontal_core_store::CoreStoreError>>,
    gate: Arc<Semaphore>,
    entered: mpsc::UnboundedReceiver<usize>,
}

impl GatedRun {
    fn start(
        f: &Fixture,
        script: impl Fn(usize) -> Option<OwnerOutcome> + Send + Sync + 'static,
    ) -> Self {
        let (entered, rx) = mpsc::unbounded_channel();
        let gate = Arc::new(Semaphore::new(0));
        let owners = Arc::new(GatedPrepareOwners {
            inner: f.owners.clone(),
            script: Box::new(script),
            polls: AtomicUsize::new(0),
            entered,
            gate: gate.clone(),
        });
        let store = f.store.clone();
        let relay = f.relay.clone();
        let clock = f.clock.clone();
        let handle =
            tokio::spawn(async move { Driver::new(store, relay, owners, clock).run(RUN).await });
        Self {
            handle,
            gate,
            entered: rx,
        }
    }

    async fn parked_at(&mut self, poll: usize) {
        let got = tokio::time::timeout(Duration::from_secs(60), self.entered.recv())
            .await
            .expect("driver did not park at the prepare poll in time")
            .expect("driver finished before reaching the expected prepare poll");
        assert_eq!(got, poll);
    }

    async fn release_to(&mut self, poll: usize) {
        self.gate.add_permits(1);
        self.parked_at(poll).await;
    }
}

fn stored_head(f: &Fixture) -> ImportRow {
    f.store.import_row(RUN, "head0").unwrap().unwrap()
}

#[tokio::test(start_paused = true)]
async fn import_converting_throttles_writes_and_leaves_retry_clock_alone() {
    let fixture = Fixture::new(|_| None, None);
    fixture.start(vec![fixture.project(0, "pi", false)]);
    let mut run = GatedRun::start(&fixture, |index| match index {
        0 => running(Some(json!({"done": 100, "total": 1000})), 1_000),
        1 => running(Some(json!({"done": 200, "total": 1000})), 1_000),
        2 => running(Some(json!({"done": 300, "total": 1000})), 1_000),
        // Polls 3, 4, 5 report `(100, 1000)` again.
        3..=5 => running(Some(json!({"done": 100, "total": 1000})), 1_000),
        6 => running(Some(json!({"done": 250, "total": 1000})), 1_000),
        7 => running(Some(json!({"done": 300, "total": 1000})), 1_000),
        _ => None,
    });

    run.parked_at(0).await;
    let before_first = stored_head(&fixture);
    assert_eq!(before_first.converting, None);

    // First `running` writes at once.
    run.release_to(1).await;
    let first = stored_head(&fixture);
    let first_write_ms = first.converting.unwrap().recorded_at_ms;
    assert_eq!(
        first.converting,
        Some(ImportConverting {
            recorded_at_ms: first_write_ms,
            progress: counts(100, 1000),
        })
    );
    assert_eq!(first.revision, before_first.revision + 1);
    assert_eq!(
        first_write_ms,
        first.calls[OwnerCall::Prepare.as_str()].attempted_at_ms
    );
    let attempted_at = first.calls[OwnerCall::Prepare.as_str()].attempted_at_ms;

    // Parked at poll `p` means outcomes `0..p-1` were applied.
    for p in 1..=8 {
        let row = stored_head(&fixture);
        if p < 7 {
            assert_eq!(
                row.revision, first.revision,
                "unexpected write before poll {p}"
            );
            assert_eq!(
                row.converting, first.converting,
                "unexpected counts before poll {p}"
            );
        } else {
            assert_eq!(row.revision, first.revision + 1, "revision at poll {p}");
            assert_eq!(
                row.converting,
                Some(ImportConverting {
                    recorded_at_ms: first_write_ms + 6_000,
                    progress: counts(250, 1000),
                }),
                "counts at poll {p}"
            );
        }
        assert_eq!(
            row.calls[OwnerCall::Prepare.as_str()].attempted_at_ms,
            attempted_at,
            "progress writes must not move the call's budget start"
        );
        assert_eq!(row.attempt, first.attempt);
        if p < 8 {
            run.release_to(p + 1).await;
        } else {
            run.gate.add_permits(1);
        }
    }

    run.handle.await.unwrap().unwrap();
    let final_run = fixture.run();
    assert_eq!(final_run.state, ImportRunState::Done);
    assert_eq!(find_row(&final_run, "head0").converting, None);
}

#[tokio::test(start_paused = true)]
async fn import_converting_nonsense_numbers_are_no_progress_and_never_fail() {
    let overflow: Value =
        serde_json::from_str("{\"done\":18446744073709551616,\"total\":18446744073709551617}")
            .unwrap();
    let cases = [
        (json!(null), None),
        (json!({}), None),
        (json!({"done": 10}), None),
        (json!({"done": 5}), None),
        (json!({"done": -1, "total": 10}), None),
        (json!({"done": 5, "total": -1}), None),
        (json!({"done": 11, "total": 10}), None),
        (json!({"done": 1.5, "total": 10}), None),
        (json!({"done": 5, "total": 10.5}), None),
        (json!({"done": 1.0, "total": 10}), None),
        (json!({"done": "5", "total": "10"}), None),
        (json!({"done": true, "total": 10}), None),
        (json!({"done": null, "total": 10}), None),
        (json!([5, 10]), None),
        (json!("progress"), None),
        (overflow, None),
        (json!({"done": 0, "total": 0}), counts(0, 0)),
        (
            json!({"done": 12_400, "total": 88_000}),
            counts(12_400, 88_000),
        ),
        (
            json!({"done": 88_000, "total": 88_000}),
            counts(88_000, 88_000),
        ),
    ];
    let fixture = Fixture::new(|_| None, None);
    fixture.start(vec![fixture.project(0, "pi", false)]);
    let scripted = cases.clone();
    let mut run = GatedRun::start(&fixture, move |index| {
        scripted
            .get(index)
            .and_then(|(progress, _)| running(Some(progress.clone()), 5_000))
    });

    run.parked_at(0).await;
    for (index, (_, expected)) in cases.iter().enumerate() {
        run.release_to(index + 1).await;
        let current = stored_head(&fixture);
        assert_eq!(
            current.state,
            ImportRowState::Running,
            "nonsense progress must not stop the row (case {index})"
        );
        assert_eq!(
            current.converting.map(|c| c.progress),
            Some(*expected),
            "case {index} should be stored as a running snapshot with expected counts"
        );
    }

    // One more poll returns the default successful preparation.
    run.gate.add_permits(1);
    run.handle.await.unwrap().unwrap();
    let final_run = fixture.run();
    assert_eq!(final_run.state, ImportRunState::Done);
    assert_eq!(find_row(&final_run, "head0").converting, None);
}

#[tokio::test(start_paused = true)]
async fn import_converting_give_up_keeps_twenty_minute_budget_and_clears_member() {
    let fixture = Fixture::new(
        |req| {
            if req.call != OwnerCall::Prepare {
                return None;
            }
            running(Some(json!({"done": 500, "total": 100_000})), 60_000)
        },
        None,
    );
    fixture.start(vec![fixture.project(0, "pi", false)]);
    fixture.driver().run(RUN).await.unwrap();

    let head = find_row(&fixture.run(), "head0").clone();
    assert_eq!(head.step, ImportStep::Prepare);
    assert_eq!(head.state, ImportRowState::Failed);
    assert_eq!(head.converting, None);
    let failure = head.failure.unwrap();
    assert_eq!(failure.code, "owner_unavailable");
    assert_eq!(
        failure.detail["gave_up_after"]["last_retry_code"],
        "running"
    );
    assert_eq!(failure.detail["gave_up_after"]["calls"], 20);
    assert_eq!(failure.detail["gave_up_after"]["elapsed_ms"], 1_200_000);
}

#[tokio::test(start_paused = true)]
async fn import_converting_survives_restart_until_prepare_finishes() {
    let finish = Arc::new(AtomicBool::new(false));
    let answer = finish.clone();
    let fixture = Fixture::new(|_| None, None);
    fixture.start(vec![fixture.project(0, "pi", false)]);
    let mut run = GatedRun::start(&fixture, move |_index| {
        if answer.load(Ordering::SeqCst) {
            None
        } else {
            running(Some(json!({"done": 12_400, "total": 88_000})), 1_000)
        }
    });

    run.parked_at(0).await;
    run.release_to(1).await;
    assert_eq!(
        stored_head(&fixture).converting.and_then(|c| c.progress),
        counts(12_400, 88_000)
    );

    // Cancel the driver while it is parked before poll 1, then reopen the store.
    run.handle.abort();
    let _ = run.handle.await;
    let fixture = fixture.reopen();
    let resumed = stored_head(&fixture);
    assert_eq!(
        resumed.converting.and_then(|c| c.progress),
        counts(12_400, 88_000)
    );

    finish.store(true, Ordering::SeqCst);
    fixture.driver().run(RUN).await.unwrap();
    assert_eq!(stored_head(&fixture).converting, None);
    assert_eq!(fixture.run().state, ImportRunState::Done);
}

#[tokio::test(start_paused = true)]
async fn import_converting_clears_on_refusal_and_operator_retry_and_watch_sees_both() {
    let fixture = Fixture::new(|_| None, None);
    fixture.start(vec![fixture.project(0, "pi", false)]);
    let (_run, mut watch) = fixture.store.watch_import_run(RUN).unwrap().unwrap();

    let mut run = GatedRun::start(&fixture, |index| match index {
        0 => running(Some(json!({"done": 5, "total": 10})), 1_000),
        _ => stop(
            "not_enough_space",
            json!({"owner_message": "Need more space."}),
        ),
    });
    run.parked_at(0).await;
    run.release_to(1).await;
    assert_eq!(
        stored_head(&fixture).converting.and_then(|c| c.progress),
        counts(5, 10)
    );
    run.gate.add_permits(1);
    run.handle.await.unwrap().unwrap();

    let mut changes = Vec::new();
    while let Ok(Some(change)) = tokio::time::timeout(Duration::from_millis(10), watch.recv()).await
    {
        changes.push(change);
    }
    let row_frames: Vec<_> = changes
        .iter()
        .filter_map(|change| match change.as_ref() {
            ImportChange::Row(row) if row.row_id == "head0" => Some(row),
            _ => None,
        })
        .collect();
    assert!(
        row_frames
            .iter()
            .any(|row| row.converting.and_then(|c| c.progress) == counts(5, 10)),
        "watch should have seen conversion counts before refusal"
    );
    let last = row_frames.last().unwrap();
    assert_eq!(last.state, ImportRowState::Failed);
    assert_eq!(last.converting, None);

    let retried = retry_row(
        &fixture.store,
        RUN,
        "head0",
        None,
        None,
        None,
        fixture.clock.now_ms(),
    )
    .unwrap()
    .unwrap();
    assert_eq!(retried.state, ImportRowState::Pending);
    assert_eq!(retried.converting, None);
    assert_eq!(stored_head(&fixture).converting, None);
}

use std::sync::atomic::{AtomicI64, AtomicU8};

use prefrontal_base::import_run::{OwnerOutcome, OwnerRequest, Sources};
use prefrontal_core_store::import_run::{ImportConverting, ImportMessageProgress, ImportStep};
use tokio::sync::mpsc;

use super::*;

const PREPARED: &str = "prepared-converting";

struct OffsetClock {
    offset_ms: AtomicI64,
    next_byte: AtomicU8,
}

impl OffsetClock {
    fn new() -> Self {
        Self {
            offset_ms: AtomicI64::new(0),
            next_byte: AtomicU8::new(1),
        }
    }

    fn advance_ms(&self, ms: i64) {
        self.offset_ms.fetch_add(ms, Ordering::SeqCst);
    }
}

impl Sources for OffsetClock {
    fn now_ms(&self) -> i64 {
        NOW + self.offset_ms.load(Ordering::SeqCst)
    }

    fn fill_random(&self, bytes: &mut [u8]) {
        for byte in bytes {
            *byte = self.next_byte.fetch_add(1, Ordering::SeqCst);
        }
    }
}

fn running_reply(progress: Option<Value>) -> OwnerOutcome {
    OwnerOutcome::Retry {
        code: "running".into(),
        retry_after: Some(Duration::from_millis(10)),
        progress,
    }
}

fn prepared_reply() -> OwnerOutcome {
    OwnerOutcome::Done {
        reply: json!({"prepared": {"prepare_id": PREPARED, "expires_at_ms": NOW + 3_600_000}}),
        binding: None,
    }
}

/// Hands `Prepare` calls to the test one reply at a time. `called` fires when the
/// driver enters a `Prepare` call and waits for a reply, so receiving signal `k+1`
/// proves outcome `k` was already processed and stored.
struct ChannelPrepareOwner {
    inner: Owner,
    called_tx: mpsc::UnboundedSender<()>,
    reply_rx: tokio::sync::Mutex<mpsc::UnboundedReceiver<OwnerOutcome>>,
}

#[async_trait::async_trait]
impl Owners for ChannelPrepareOwner {
    async fn call(&self, req: OwnerRequest<'_>) -> OwnerOutcome {
        if req.call != OwnerCall::Prepare {
            return self.inner.call(req).await;
        }
        let _ = self.called_tx.send(());
        self.reply_rx
            .lock()
            .await
            .recv()
            .await
            .expect("test supplies every scripted prepare reply")
    }

    async fn discard(&self, prepare_id: &str) -> OwnerOutcome {
        self.inner.discard(prepare_id).await
    }
}

struct ScriptedRun {
    handle: tokio::task::JoinHandle<Result<(), prefrontal_core_store::CoreStoreError>>,
    called_rx: mpsc::UnboundedReceiver<()>,
    reply_tx: mpsc::UnboundedSender<OwnerOutcome>,
}

impl ScriptedRun {
    fn start(f: &Fixture, import_id: &str, clock: Arc<OffsetClock>) -> Self {
        let (called_tx, called_rx) = mpsc::unbounded_channel();
        let (reply_tx, reply_rx) = mpsc::unbounded_channel();
        let owner = Arc::new(ChannelPrepareOwner {
            inner: Owner::new(false),
            called_tx,
            reply_rx: tokio::sync::Mutex::new(reply_rx),
        });
        let driver = Driver::new(f.store.clone(), f.relay.clone(), owner, clock);
        let import_id = import_id.to_owned();
        let handle = tokio::spawn(async move { driver.run(&import_id).await });
        Self {
            handle,
            called_rx,
            reply_tx,
        }
    }

    async fn wait_entered(&mut self) {
        tokio::time::timeout(Duration::from_secs(10), self.called_rx.recv())
            .await
            .expect("driver did not enter prepare in time")
            .expect("driver stopped calling prepare unexpectedly");
    }

    fn send(&self, outcome: OwnerOutcome) {
        self.reply_tx
            .send(outcome)
            .expect("prepare reply receiver dropped");
    }

    /// Send the next `prepare` reply and wait until the driver asks again.
    async fn reply_and_wait_next_poll(&mut self, outcome: OwnerOutcome) {
        self.send(outcome);
        self.wait_entered().await;
    }
}

fn status_row(status: &Value, row_id: &str) -> Value {
    status["import"]["rows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["rowId"] == row_id)
        .unwrap()
        .clone()
}

fn has_member(row: &Value, member: &str) -> bool {
    row.as_object().unwrap().contains_key(member)
}

#[tokio::test(start_paused = true)]
async fn import_converting_views_running_with_progress_without_then_success() {
    let f = Fixture::new();
    let id = text(&f.start(f.params()).await.unwrap(), "importId");
    let head_id = f.head_id(&id);
    let clock = Arc::new(OffsetClock::new());
    let mut run = ScriptedRun::start(&f, &id, clock.clone());

    run.wait_entered().await;
    run.reply_and_wait_next_poll(running_reply(Some(
        json!({"done": 12_400, "total": 88_000}),
    )))
    .await;
    let params = json!({"importId": id});
    let status = f.ops().status(params.clone()).unwrap();
    let row = status_row(&status, &head_id);
    assert_eq!(row["state"], "running");
    assert_eq!(row["step"], "prepare");
    assert_eq!(
        row["converting"],
        json!({"done_messages": 12_400, "all_messages": 88_000})
    );

    // A later poll with no progress (waiting for a slot) shows `{}`.
    clock.advance_ms(5_000);
    run.reply_and_wait_next_poll(running_reply(None)).await;
    let status = f.ops().status(params.clone()).unwrap();
    let row = status_row(&status, &head_id);
    assert_eq!(row["state"], "running");
    assert_eq!(row["step"], "prepare");
    assert_eq!(row["converting"], json!({}));

    run.send(prepared_reply());
    run.handle.await.unwrap().unwrap();
    let status = f.ops().status(params).unwrap();
    assert_eq!(status["import"]["state"], "done");
    let row = status_row(&status, &head_id);
    assert_eq!(row["state"], "done");
    assert!(!has_member(&row, "converting"));
}

#[tokio::test]
async fn import_converting_member_absent_outside_running_prepare() {
    let f = Fixture::new();
    let id = text(&f.start(f.params()).await.unwrap(), "importId");
    let head_id = f.head_id(&id);
    let run = f.store.import_run(&id).unwrap().unwrap();
    let missing: MissingPersona = Arc::new(|_| false);
    let base_row = run.rows.iter().find(|row| row.row_id == head_id).unwrap();
    let snapshot = |state, step| {
        let mut row = base_row.clone();
        row.state = state;
        row.step = step;
        row.waiting_on = None;
        row.converting = Some(ImportConverting {
            recorded_at_ms: NOW,
            progress: Some(ImportMessageProgress {
                done_messages: 5,
                all_messages: 10,
            }),
        });
        row
    };

    let running = snapshot(ImportRowState::Running, ImportStep::Prepare);
    let view = row_view(&run.projects, &(&running).into(), false, &missing);
    assert!(has_member(&view, "converting"));

    for (state, step) in [
        (ImportRowState::Pending, ImportStep::Prepare),
        (ImportRowState::Failed, ImportStep::Prepare),
        (ImportRowState::Done, ImportStep::Prepare),
        (ImportRowState::Running, ImportStep::Check),
        (ImportRowState::Running, ImportStep::Create),
        (ImportRowState::Running, ImportStep::Install),
    ] {
        let row = snapshot(state, step);
        let view = row_view(&run.projects, &(&row).into(), false, &missing);
        assert!(
            !has_member(&view, "converting"),
            "converting shown for {state:?} on {step:?}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn import_converting_gone_after_refusal_and_after_retry() {
    let f = Fixture::new();
    let id = text(&f.start(f.params()).await.unwrap(), "importId");
    let head_id = f.head_id(&id);
    let mut watch = f.ops().watch(json!({"importId": id})).unwrap();
    let initial = watch.next().await.unwrap().unwrap();
    assert_eq!(initial["kind"], "resync");

    let clock = Arc::new(OffsetClock::new());
    let mut run = ScriptedRun::start(&f, &id, clock);
    run.wait_entered().await;
    run.reply_and_wait_next_poll(running_reply(Some(json!({"done": 10, "total": 50}))))
        .await;
    let status = f.ops().status(json!({"importId": id})).unwrap();
    assert_eq!(
        status_row(&status, &head_id)["converting"],
        json!({"done_messages": 10, "all_messages": 50})
    );

    run.send(OwnerOutcome::Stop {
        code: "not_enough_space".into(),
        detail: json!({"owner_message": "The chat needs more free space on the disk."}),
    });
    run.handle.await.unwrap().unwrap();

    let status = f.ops().status(json!({"importId": id})).unwrap();
    assert_eq!(status["import"]["state"], "stopped");
    let failed = status_row(&status, &head_id);
    assert_eq!(failed["state"], "failed");
    assert_eq!(failed["stopped"]["code"], "not_enough_space");
    assert!(!has_member(&failed, "converting"));

    // The watch stream ends after its terminal `import` frame.
    let mut frames = Vec::new();
    while let Some(frame) = tokio::time::timeout(Duration::from_secs(5), watch.next())
        .await
        .unwrap()
        .unwrap()
    {
        frames.push(frame);
    }
    assert!(frames.iter().any(|frame| {
        frame["kind"] == "row"
            && frame["row"]["rowId"] == head_id
            && frame["row"]["converting"] == json!({"done_messages": 10, "all_messages": 50})
    }));
    let terminal_import = &frames.last().unwrap()["import"];
    assert_eq!(terminal_import["state"], "stopped");
    let terminal_row = terminal_import["rows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["rowId"] == head_id)
        .unwrap();
    assert_eq!(terminal_row["state"], "failed");
    assert!(!has_member(terminal_row, "converting"));

    // Operator retry returns a pending row view and persists without `converting`.
    let retried = f
        .ops()
        .retry(json!({"importId": id, "rowId": head_id}))
        .unwrap();
    assert_eq!(retried["row"]["state"], "pending");
    assert!(!has_member(&retried["row"], "converting"));
    let after = f.ops().status(json!({"importId": id})).unwrap();
    let head_after = status_row(&after, &head_id);
    assert_eq!(head_after["state"], "pending");
    assert!(!has_member(&head_after, "converting"));
}

#[tokio::test(start_paused = true)]
async fn import_converting_watch_sends_the_row_when_numbers_change() {
    let f = Fixture::new();
    let id = text(&f.start(f.params()).await.unwrap(), "importId");
    let head_id = f.head_id(&id);
    let mut watch = f.ops().watch(json!({"importId": id})).unwrap();

    let clock = Arc::new(OffsetClock::new());
    let mut run = ScriptedRun::start(&f, &id, clock.clone());

    run.wait_entered().await;
    // First `running` writes at once.
    run.reply_and_wait_next_poll(running_reply(Some(json!({"done": 100, "total": 1000}))))
        .await;
    // Within five seconds: changed numbers are not written and not announced.
    run.reply_and_wait_next_poll(running_reply(Some(json!({"done": 111, "total": 1000}))))
        .await;
    // After five seconds with changed numbers: written and announced.
    clock.advance_ms(5_000);
    run.reply_and_wait_next_poll(running_reply(Some(json!({"done": 200, "total": 1000}))))
        .await;
    // Five seconds later `running` without progress changes the snapshot to `{}`.
    clock.advance_ms(5_000);
    run.reply_and_wait_next_poll(running_reply(None)).await;
    run.send(prepared_reply());
    run.handle.await.unwrap().unwrap();

    let mut row_views = Vec::new();
    while let Some(frame) = tokio::time::timeout(Duration::from_secs(5), watch.next())
        .await
        .unwrap()
        .unwrap()
    {
        if frame["kind"] == "row" && frame["row"]["rowId"] == head_id {
            row_views.push(frame["row"].clone());
        }
    }
    assert!(!row_views.is_empty());
    let converting_values: Vec<&Value> = row_views
        .iter()
        .filter_map(|row| row.get("converting"))
        .collect();
    assert_eq!(
        converting_values,
        [
            &json!({"done_messages": 100, "all_messages": 1000}),
            &json!({"done_messages": 200, "all_messages": 1000}),
            &json!({}),
        ]
    );
    let last = row_views.last().unwrap();
    assert_eq!(last["state"], "done");
    assert!(!has_member(last, "converting"));
}

pub(super) async fn capture(samples: &mut Samples) {
    for (case, progress) in [
        (
            "status-converting",
            Some(ImportMessageProgress {
                done_messages: 12_400,
                all_messages: 88_000,
            }),
        ),
        ("status-converting-waits", None),
    ] {
        let f = Fixture::new();
        let id = text(&f.start(f.params()).await.unwrap(), "importId");
        let head_id = f.head_id(&id);

        let run = f.store.import_run(&id).unwrap().unwrap();
        let knowledge = run.rows.iter().find(|row| row.role.is_none()).unwrap();
        let mut next = knowledge.clone();
        next.state = ImportRowState::Done;
        assert_eq!(
            f.store.advance_import_row(knowledge, &next, NOW).unwrap(),
            ImportAdvance::Applied
        );

        let run = f.store.import_run(&id).unwrap().unwrap();
        let row = run.rows.iter().find(|row| row.row_id == head_id).unwrap();
        let mut next = row.clone();
        next.state = ImportRowState::Running;
        next.step = ImportStep::Prepare;
        next.waiting_on = None;
        next.converting = Some(ImportConverting {
            recorded_at_ms: NOW,
            progress,
        });
        assert_eq!(
            f.store.advance_import_row(row, &next, NOW).unwrap(),
            ImportAdvance::Applied
        );

        let params = json!({"importId": id});
        let status = f.ops().status(params.clone()).unwrap();
        let view = status_row(&status, &head_id);
        let expected = match &progress {
            Some(p) => json!({"done_messages": p.done_messages, "all_messages": p.all_messages}),
            None => json!({}),
        };
        assert_eq!(view["converting"], expected);
        assert_eq!(view["step"], "prepare");
        samples.add(case, STATUS, params, vec![status], &f.root);
    }
}

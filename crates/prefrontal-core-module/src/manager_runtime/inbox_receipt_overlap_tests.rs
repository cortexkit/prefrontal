use std::{
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed},
        Arc,
    },
    time::{Duration, Instant},
};

use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};
use prefrontal_core_store::{
    inbox::{read_metrics::measure_inbox_reads, DndLayerKey, InboxContext, InboxTarget},
    ScratchDir,
};
use serde_json::{json, Value};
use subc_protocol::ErrorBody;
use tokio::sync::{mpsc, Notify, Semaphore};

use super::{now_ms, ManagerRuntime};
use crate::{inbox::runner_head::RunnerHeadSender, test_runtime::runner_heads::CapturedSender};

tokio::task_local! {
    pub(super) static HEAD_SENDER: Arc<dyn RunnerHeadSender>;
}

const ORDINARY: &str = "head-ordinary";
const FIRST_QUEUED: &str = "head-queued-00";
const HANG_GUARD: Duration = Duration::from_secs(5);

struct Sent {
    head: String,
    id: String,
    at: Instant,
}

struct Script {
    armed: AtomicBool,
    retract: bool,
    reads: AtomicUsize,
    sends: AtomicUsize,
    entered: Notify,
    release: Semaphore,
    sent: mpsc::UnboundedSender<Sent>,
}

#[async_trait::async_trait]
impl RunnerHeadSender for Script {
    async fn send(&self, head: &str, request: Value) -> Result<Value, ErrorBody> {
        self.sends.fetch_add(1, Relaxed);
        self.sent
            .send(Sent {
                head: head.into(),
                id: request["send_id"].as_str().unwrap().into(),
                at: Instant::now(),
            })
            .unwrap();
        if head == ORDINARY || (self.retract && self.release.is_closed()) {
            Ok(json!({"state":"active", "delivered":{"as":"turn", "ref":"fixture-run"}}))
        } else {
            Ok(json!({"state":"pending", "submission_id":"fixture-pending"}))
        }
    }

    async fn queued_status(&self, _: &str, _: &str) -> Result<Option<Value>, ErrorBody> {
        if self.reads.fetch_add(1, Relaxed) == 0 && self.armed.load(Relaxed) {
            self.entered.notify_one();
            assert!(self.release.acquire().await.is_err());
            if self.retract {
                return Err(ErrorBody::new(
                    cortexkit_role_llm_runner::errors::SEND_RETRACTED,
                    "fixture receipt: retracted",
                ));
            }
        }
        Ok(Some(
            json!({"state":"pending", "submission_id":"fixture-pending"}),
        ))
    }
}

struct Fixture {
    rt: Arc<ManagerRuntime>,
    script: Arc<Script>,
    sent: mpsc::UnboundedReceiver<Sent>,
    _dir: ScratchDir,
}

impl Fixture {
    async fn new(receipts: usize, retract: bool) -> Self {
        let dir = ScratchDir::new("inbox-receipt-overlap");
        let path = dir.join("core.sqlite");
        let store = Arc::new(
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "inbox-receipt-overlap",
                path.to_string_lossy(),
            ))
            .unwrap(),
        );
        let (tx, sent) = mpsc::unbounded_channel();
        let mut f = Self {
            rt: Arc::new(ManagerRuntime::new_for_tests(
                store,
                dir.join("absent-subc.json"),
                path,
                dir.path().to_owned(),
            )),
            script: Arc::new(Script {
                armed: AtomicBool::new(false),
                retract,
                reads: AtomicUsize::new(0),
                sends: AtomicUsize::new(0),
                entered: Notify::new(),
                release: Semaphore::new(0),
                sent: tx,
            }),
            sent,
            _dir: dir,
        };
        f.register("ordinary");
        for n in 0..receipts {
            let session = format!("queued-{n:02}");
            f.register(&session);
            f.enqueue(&session, "seed");
        }
        assert!(f.rt.recover_inbox_on_boot());
        let (_, _, failed) = f.pass().await;
        assert!(!failed);
        for _ in 0..receipts {
            let sent = f.next_send().await;
            let attempt =
                f.rt.store
                    .inbox_attempt_by_send_id(&sent.id)
                    .unwrap()
                    .unwrap();
            assert!(attempt.send_returned_at_ms.is_some(), "seed send returned");
        }
        f.script.reads.store(0, Relaxed);
        f.script.sends.store(0, Relaxed);
        f.script.armed.store(true, Relaxed);
        f.enqueue("ordinary", "ordinary");
        f
    }

    fn register(&self, session: &str) {
        self.rt
            .prepare_pi_runner_head_for_tests(session, self._dir.path());
        CapturedSender::observe(&self.rt, session, true);
    }

    fn enqueue(&self, session: &str, key: &str) -> String {
        self.enqueue_at(session, key, None)
    }

    fn enqueue_at(&self, session: &str, key: &str, deliver_after_ms: Option<i64>) -> String {
        let mut notice = Notice::new(key, Content::text("Fixture notice"), Attention::Wake);
        notice.deliver_after_ms = deliver_after_ms.map(|at| at.try_into().unwrap());
        let target = InboxTarget::Head(format!("head-{session}"));
        let id = self
            .rt
            .store
            .inbox_insert(
                &InboxContext::core("fixture_notice", Attention::Wake),
                &target,
                &notice,
                &[],
                now_ms(),
            )
            .unwrap()
            .unwrap()
            .item_id
            .unwrap();
        self.rt.elapse_runner_quiet_window_for_tests(session);
        id
    }

    async fn pass(&self) -> (usize, Option<i64>, bool) {
        HEAD_SENDER
            .scope(
                self.script.clone(),
                self.rt.run_inbox_scheduler_pass_checked(),
            )
            .await
    }

    async fn next_send(&mut self) -> Sent {
        tokio::time::timeout(HANG_GUARD, self.sent.recv())
            .await
            .expect("scheduler must reach the scripted sender")
            .unwrap()
    }
}

/// The first selection saw this notice before its time, and the second one
/// covers only the heads whose receipts were awaited.
#[tokio::test]
async fn a_notice_that_comes_due_during_a_slow_receipt_goes_out_in_the_next_pass() {
    let mut f = Fixture::new(1, true).await;
    f.register("later");
    let due = now_ms() + 400;
    f.enqueue_at("later", "later", Some(due));
    let script = f.script.clone();
    let pass = {
        let rt = f.rt.clone();
        let script = script.clone();
        tokio::spawn(HEAD_SENDER.scope(script, async move {
            rt.run_inbox_scheduler_pass_checked().await
        }))
    };
    tokio::time::timeout(HANG_GUARD, script.entered.notified())
        .await
        .unwrap();
    assert_eq!(f.next_send().await.head, ORDINARY);
    assert!(
        now_ms() < due,
        "the first selection must run before the due time"
    );
    while now_ms() <= due {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    script.release.close();
    let (_, next, failed) = tokio::time::timeout(HANG_GUARD, pass)
        .await
        .unwrap()
        .unwrap();
    assert!(!failed);
    assert!(
        next.is_some_and(|at| at <= due),
        "the passed time must still ask for a pass: {next:?}, due {due}"
    );

    let started = now_ms();
    let (_, next, failed) = f.pass().await;
    assert!(!failed);
    assert!(
        next.is_none_or(|at| at > started),
        "a passed time asks only once: {next:?}, due {due}"
    );
    // The first pass also sends for the head whose receipt was retracted.
    while f.next_send().await.head != "head-later" {}
}

/// The hold was in force when the pass chose what goes out, and over when the
/// pass read the clocks.
#[tokio::test]
async fn a_hold_that_ends_during_a_slow_receipt_is_lifted_in_the_next_pass() {
    let mut f = Fixture::new(1, true).await;
    f.register("held");
    let until = now_ms() + 400;
    f.rt.store
        .inbox_dnd_set(&DndLayerKey::UserAgent("head-held".into()), until, now_ms())
        .unwrap()
        .unwrap();
    f.enqueue("held", "held");
    let script = f.script.clone();
    let pass = {
        let rt = f.rt.clone();
        let script = script.clone();
        tokio::spawn(HEAD_SENDER.scope(script, async move {
            rt.run_inbox_scheduler_pass_checked().await
        }))
    };
    tokio::time::timeout(HANG_GUARD, script.entered.notified())
        .await
        .unwrap();
    assert_eq!(f.next_send().await.head, ORDINARY);
    assert!(
        now_ms() < until,
        "the first selection must run while the hold is in force"
    );
    while now_ms() <= until {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    script.release.close();
    let (_, next, failed) = tokio::time::timeout(HANG_GUARD, pass)
        .await
        .unwrap()
        .unwrap();
    assert!(!failed);
    // If this pass already ended the hold itself, that change asks for the next pass.
    let ended = f.rt.store.inbox_dnd_layers().unwrap().is_empty();
    assert!(
        ended || next.is_some_and(|at| at <= until),
        "the end of the hold must still ask for a pass: {next:?}, until {until}"
    );

    let started = now_ms();
    let (_, next, failed) = f.pass().await;
    assert!(!failed);
    assert!(
        next.is_none_or(|at| at > started),
        "a passed end asks only once: {next:?}, until {until}"
    );
    // The first pass also sends for the head whose receipt was retracted.
    while f.next_send().await.head != "head-held" {}
}

#[test]
fn inbox_scheduler_parallel_pass_visits_parked_head_while_receipt_waits() {
    let executor = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    executor.block_on(async {
        let mut f = Fixture::new(1, false).await;
        f.register("parallel");
        let target = InboxTarget::Head("head-parallel".into());
        f.rt.store.inbox_insert(
            &InboxContext::core("fixture_notice", Attention::Ride),
            &target,
            &Notice::new("ride", Content::text("wait for a wake"), Attention::Ride),
            &[], now_ms(),
        ).unwrap().unwrap();

        let rt = f.rt.clone();
        rt.inbox.scheduler_state().take_parking_metrics();
        let script = f.script.clone();
        let first = HEAD_SENDER.scope(script.clone(), rt.run_inbox_scheduler_pass_checked());
        tokio::pin!(first);
        tokio::time::timeout(HANG_GUARD, async {
            tokio::select! {
                result = &mut first => panic!("first pass completed before its receipt: {result:?}"),
                sent = async { script.entered.notified().await; f.next_send().await } => assert_eq!(sent.head, ORDINARY),
            }
        }).await.unwrap();
        assert_eq!(rt.inbox.scheduler_state().take_parking_metrics().pending, 2);

        f.enqueue("parallel", "arrived during receipt");
        tokio::time::timeout(HANG_GUARD, async {
            tokio::select! {
                result = &mut first => panic!("first pass completed before its receipt: {result:?}"),
                second = f.pass() => assert!(!second.2),
            }
        }).await.expect("second pass must not wait for the first pass's runner receipt");
        assert_eq!(f.next_send().await.head, "head-parallel");

        script.release.close();
        let (_, _, failed) = tokio::time::timeout(HANG_GUARD, first).await.unwrap();
        assert!(!failed);
    });
}

#[test]
fn slow_runner_receipt_does_not_block_an_unrelated_head() {
    let executor = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    if std::env::var_os("PREFRONTAL_RECEIPT_TRIAL").is_some() {
        measure_receipt_overlap(&executor);
        return;
    }
    executor.block_on(async {
        let mut f = Fixture::new(1, true).await;
        let same_head = f.enqueue("queued-00", "same-head");
        // The store permits a fresh wake after this owner's grace period. The
        // pass must still finish its in-flight receipt before trying that head.
        rusqlite::Connection::open(&f.rt.core_ctx.sqlite_path)
            .unwrap()
            .execute(
                "UPDATE inbox_attempt SET send_returned_at_ms=?2 WHERE target_id=?1",
                rusqlite::params![FIRST_QUEUED, now_ms() - 16 * 60_000],
            )
            .unwrap();
        assert_eq!(
            f.rt.store
                .inbox_overdue_runner_queue_owners(now_ms())
                .unwrap()
                .len(),
            1
        );
        let rt = f.rt.clone();
        let script = f.script.clone();
        let pass = HEAD_SENDER.scope(script.clone(), rt.run_inbox_scheduler_pass_checked());
        tokio::pin!(pass);

        // Keep polling the pass but don't release the runner until the other
        // head reaches its sender. A serial pass cannot make this progress.
        tokio::time::timeout(HANG_GUARD, async {
            tokio::select! {
                result = &mut pass => panic!("pass completed before its receipt: {result:?}"),
                sent = async {
                    script.entered.notified().await;
                    f.next_send().await
                } => assert_eq!(sent.head, ORDINARY),
            }
        })
        .await
        .expect("an unrelated head must send while the receipt read is blocked");
        assert!(f
            .rt
            .store
            .inbox_pending_items(&InboxTarget::Head(FIRST_QUEUED.into()))
            .unwrap()
            .iter()
            .any(|item| item.item_id == same_head));
        assert_eq!(script.sends.load(Relaxed), 1, "same-head work is fenced");

        script.release.close();
        let (rows, _, failed) = tokio::time::timeout(HANG_GUARD, pass).await.unwrap();
        assert!(!failed);
        assert_eq!(rows, 2, "retraction frees a claim in the same pass");
        assert_eq!(f.next_send().await.head, FIRST_QUEUED);
        assert_eq!(script.sends.load(Relaxed), 2);
        assert_eq!(script.reads.load(Relaxed), 1);
    });
}

#[tokio::test]
async fn expired_runner_receipts_are_checked_even_when_they_appear_during_a_probe() {
    use prefrontal_core_store::inbox::{ReceiptOutcome, UNCONFIRMED_BOUND_MS};

    for expired_before_pass in [true, false] {
        let mut f = Fixture::new(2, false).await;
        let rt = f.rt.clone();
        let last = rt
            .store
            .inbox_runner_head_queued_attempts()
            .unwrap()
            .pop()
            .unwrap();
        let expire = || {
            rt.store
                .inbox_receipt(
                    &last.attempt_id,
                    &ReceiptOutcome::Unknown,
                    now_ms() - UNCONFIRMED_BOUND_MS - 60_000,
                )
                .unwrap();
            assert_eq!(
                rt.store
                    .inbox_expired_runner_receipts(now_ms())
                    .unwrap()
                    .len(),
                1
            );
        };
        if expired_before_pass {
            expire();
        }
        let script = f.script.clone();
        let pass = HEAD_SENDER.scope(script.clone(), rt.run_inbox_scheduler_pass_checked());
        tokio::pin!(pass);
        tokio::time::timeout(HANG_GUARD, async {
            tokio::select! {
                biased;
                result = &mut pass => panic!("pass completed before its receipt: {result:?}"),
                () = script.entered.notified() => (),
            }
        })
        .await
        .unwrap();
        if expired_before_pass {
            assert_eq!(
                rt.store
                    .inbox_pending_items(&InboxTarget::Head(ORDINARY.into()))
                    .unwrap()
                    .len(),
                1,
                "an already due final receipt keeps selection serial"
            );
        } else {
            assert_eq!(f.next_send().await.head, ORDINARY);
            // Make the second attempt eligible for a final check without
            // waiting an hour or assuming anything about executor timing.
            expire();
        }
        script.release.close();
        let (rows, _, failed) = tokio::time::timeout(HANG_GUARD, pass).await.unwrap();
        assert!(!failed);
        assert_eq!(rows, 1);
        assert_eq!(script.reads.load(Relaxed), 2, "queued and final probes ran");
        if expired_before_pass {
            assert_eq!(f.next_send().await.head, ORDINARY);
        }
    }
}

fn measure_receipt_overlap(executor: &tokio::runtime::Runtime) {
    for receipts in [0, 1, 16] {
        for sample in 0..=7 {
            let mut f = executor.block_on(Fixture::new(receipts, false));
            let script = f.script.clone();
            let (wall_start, start) = (now_ms(), Instant::now());
            let (((pass_time, (rows, _, failed)), sent), reads) = measure_inbox_reads(|| {
                executor.block_on(async {
                    let (result, _) = tokio::join!(
                        async {
                            let report = f.pass().await;
                            (start.elapsed(), report)
                        },
                        async {
                            if receipts > 0 {
                                tokio::time::timeout(HANG_GUARD, script.entered.notified())
                                    .await
                                    .expect("receipt lookup enters the latch");
                                tokio::time::sleep(Duration::from_millis(150)).await;
                                script.release.close();
                            }
                        },
                    );
                    (result, f.next_send().await)
                })
            });
            assert!(!failed);
            assert_eq!(rows, 1);
            assert_eq!(sent.head, ORDINARY);
            let attempt =
                f.rt.store
                    .inbox_attempt_by_send_id(&sent.id)
                    .unwrap()
                    .unwrap();
            let receipt_reads = script.reads.load(Relaxed);
            assert_eq!(receipt_reads, receipts);
            assert_eq!(script.sends.load(Relaxed), 1);
            if sample == 0 {
                let ops: Vec<_> = reads.keys().map(|(_, op)| op).collect();
                eprintln!("receipt trial metrics receipts={receipts} ops={ops:?}");
            } else {
                let reads: usize = reads.values().map(|metric| metric.calls).sum();
                eprintln!(
                    "receipt trial receipts={receipts} sample={sample} claim_ms={} send_us={} pass_us={} queued_status={} sends={} reads={reads}",
                    attempt.created_at_ms - wall_start,
                    sent.at.duration_since(start).as_micros(),
                    pass_time.as_micros(),
                    receipt_reads,
                    script.sends.load(Relaxed),
                );
            }
        }
    }
}

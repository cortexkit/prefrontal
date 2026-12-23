use std::{
    future::Future,
    pin::Pin,
    sync::{
        atomic::{AtomicI64, Ordering},
        Arc, Mutex,
    },
};

use serde_json::{json, Value};

use super::*;
use crate::llm_runner_consumer::{
    decode_send_reply_envelope, mapped_module_error, LlmRunnerSendReply, OP_SESSION_SEND,
};

mod wire;

fn texts(text: &str) -> CatalogContinuationTexts {
    CatalogContinuationTexts {
        head: text.into(),
        worker: text.into(),
        lane: text.into(),
        seat: text.into(),
        gather: text.into(),
        summary: text.into(),
    }
}

#[derive(Default)]
struct Script(Mutex<Vec<CatalogTrust>>);

impl CatalogTrustReader for Script {
    fn read(&self) -> Pin<Box<dyn Future<Output = CatalogTrust> + Send + '_>> {
        Box::pin(async { self.0.lock().unwrap().remove(0) })
    }

    fn is_missing(&self) -> bool {
        self.0.lock().unwrap().first() == Some(&CatalogTrust::Absent)
    }
}

fn test_policy(answers: Vec<CatalogTrust>, text: &str) -> (CatalogPolicy, Arc<AtomicI64>) {
    let clock = Arc::new(AtomicI64::new(0));
    let ticks = clock.clone();
    let policy = CatalogPolicy::with_clock(
        Arc::new(Script(Mutex::new(answers))),
        texts(text),
        move || ticks.load(Ordering::SeqCst),
    );
    (policy, clock)
}

fn send(id: &str) -> CatalogSend {
    CatalogSend {
        session_id: "synthetic-session".into(),
        send_id: id.into(),
        submission_id: None,
        run_id: None,
    }
}

fn direct(policy: &CatalogPolicy, id: &str) -> CatalogBlock {
    let error = mapped_module_error(
        OP_SESSION_SEND,
        subc_protocol::ErrorBody::new("catalog_withdrawn", "synthetic"),
    );
    policy.direct_send_refusal(&send(id), &error).unwrap()
}

fn receipt(value: Value) -> LlmRunnerSendReply {
    decode_send_reply_envelope(
        "session.send_status",
        &serde_json::to_vec(&json!({"result": value})).unwrap(),
    )
    .unwrap()
}

#[test]
fn delayed_original_turn_requires_the_unresolved_send_and_is_recorded_once() {
    let (policy, _) = test_policy(Vec::new(), "test continuation");
    let mut hold = CatalogHold::new("hold".into(), direct(&policy, "original"), 0);
    let reply = receipt(
        json!({"state":"active", "run_id":"run", "send_id":"original",
        "delivered":{"as":"turn","ref":"run"}}),
    );
    let original = send("original");
    let touched = hold.clone();
    assert!(!hold.record_delayed_original_turn(&send("older"), &reply));
    assert!(!hold.record_delayed_original_turn(
        &CatalogSend {
            run_id: Some("wrong-run".into()),
            ..original.clone()
        },
        &reply
    ));
    assert_eq!(hold, touched);
    assert!(hold.record_delayed_original_turn(&original, &reply));
    assert_eq!(hold.state(), CatalogHoldState::Episode);
    assert_eq!(hold.next_check_at_ms(), None);
    assert!(!hold.record_delayed_original_turn(&original, &reply));
}

fn delivered(run: &str) -> LlmRunnerSendReply {
    receipt(json!({"state":"finished", "reason":"error", "delivered":{"as":"turn","ref":run}}))
}

fn stopped(policy: &CatalogPolicy, sent: &CatalogSend, run: &str, steps: u64) -> CatalogBlock {
    let full = serde_json::from_value(json!({
        "state":"error", "usage":{"steps":steps}, "awaits":{"party":"caller","since_ms":0},
        "error":{"provider_code":"catalog_withdrawn","class":"transient","cause":"model_list_replaced"}
    })).unwrap();
    let full = policy
        .full_run_status(&sent.session_id, run, &full)
        .unwrap();
    policy
        .stopped_turn(sent, sent, &delivered(run), &full)
        .unwrap()
}

fn round_trip(hold: &CatalogHold) -> CatalogHold {
    serde_json::from_slice(&serde_json::to_vec(hold).unwrap()).unwrap()
}

fn verified(id: &str) -> CatalogTrust {
    CatalogTrust::Verified { id: id.into() }
}

#[tokio::test]
async fn synthetic_schedule_and_withdrawn_id_survive_restart() {
    let (policy, clock) = test_policy(
        vec![
            CatalogTrust::Withdrawn { id: "A".into() },
            CatalogTrust::Unavailable,         // A file that can't be read.
            CatalogTrust::Unavailable,         // A file with an unknown format.
            CatalogTrust::FirstReleasePending, // A pending ID is deliberately not exposed by the port.
            CatalogTrust::Unavailable,
            verified("A"),
            verified("A"),
            verified("B"),
        ],
        "synthetic continuation",
    );
    let mut hold = CatalogHold::new("hold".into(), direct(&policy, "send"), 0);
    let mut now = 0;
    for (index, delay) in [
        30_000, 60_000, 120_000, 240_000, 480_000, 900_000, 900_000, 900_000,
    ]
    .into_iter()
    .enumerate()
    {
        now += delay;
        assert_eq!(hold.next_check_at_ms(), Some(now));
        assert!(!hold.bind_release_send(send("send")));
        clock.store(now - 1, Ordering::SeqCst);
        assert!(policy.check_batch(&[&hold], None).await.is_none());
        clock.store(now, Ordering::SeqCst);
        let check = policy.check_batch(&[&hold], None).await.unwrap();
        assert!(policy.apply_check(&mut hold, &check, CatalogSurface::Worker));
        assert!(!policy.apply_check(&mut hold, &check, CatalogSurface::Worker));
        assert_eq!(hold.withdrawn_id(), Some("A"));
        if index < 7 {
            assert_eq!(hold.state(), CatalogHoldState::Waiting);
        }
        hold = round_trip(&hold);
    }
    assert_eq!(hold.state(), CatalogHoldState::Released);
    assert!(hold.bind_release_send(send("send")));
    assert!(!hold.bind_release_send(send("send")));
}

#[tokio::test]
async fn synthetic_refusal_after_release_does_not_spend_verified_id() {
    let (policy, clock) = test_policy(vec![verified("A"), verified("A")], "synthetic continuation");
    let mut hold = CatalogHold::new("hold".into(), direct(&policy, "send"), 0);
    clock.store(30_000, Ordering::SeqCst);
    let check = policy.check_batch(&[&hold], None).await.unwrap();
    assert!(policy.apply_check(&mut hold, &check, CatalogSurface::Worker));
    assert!(hold.bind_release_send(send("send")));
    let queued = receipt(
        json!({"state":"not_delivered", "reason":"catalog_withdrawn", "run_id":"not-started"}),
    );
    let block = policy
        .queued_refusal(&send("send"), &send("send"), &queued)
        .unwrap();
    assert!(hold.reblock(block.clone(), "unused".into(), 30_000));
    assert!(!hold.reblock(block, "unused".into(), 30_000));
    assert_eq!(hold.next_check_at_ms(), Some(90_000));
    assert_eq!(hold.withdrawn_id(), None);
    clock.store(90_000, Ordering::SeqCst);
    let check = policy.check_batch(&[&hold], None).await.unwrap();
    assert!(policy.apply_check(&mut hold, &check, CatalogSurface::Worker));
    assert!(!hold.bind_release_send(send("send")));
    assert!(hold.bind_release_send(send("successor")));
}

#[tokio::test]
async fn synthetic_episode_progress_not_delivery_resets_the_immediate_check() {
    for steps in [0, 1] {
        let (policy, _) = test_policy(vec![verified("A")], "synthetic continuation");
        let mut hold = CatalogHold::new(
            "hold".into(),
            stopped(&policy, &send("original"), "first-run", 0),
            0,
        );
        assert_eq!(hold.next_check_at_ms(), Some(0));
        let check = policy.check_batch(&[&hold], None).await.unwrap();
        policy.apply_check(&mut hold, &check, CatalogSurface::Seat);
        let successor = send("successor");
        assert!(hold.bind_release_send(successor.clone()));
        assert!(hold.record_delivered_turn(&successor, &delivered("second-run")));
        let mut hold = round_trip(&hold);
        assert_eq!(hold.state(), CatalogHoldState::Episode);
        assert_eq!(hold.next_check_at_ms(), None);
        assert!(hold.immediate_check_used());
        let next = stopped(&policy, &successor, "second-run", steps);
        assert!(hold.reblock(next, "new-episode".into(), 100));
        assert_eq!(
            hold.next_check_at_ms(),
            Some(if steps == 0 { 60_100 } else { 100 })
        );
        assert_eq!(hold.id, if steps == 0 { "hold" } else { "new-episode" });
        assert_eq!(
            hold.kind(),
            &CatalogHoldKind::Continuation {
                stopped_run_id: "second-run".into()
            }
        );
    }
}

/// Only a run that waits for its caller may be continued. One the runner or a
/// person will move on by itself would otherwise get a second turn.
#[test]
fn a_stopped_run_waiting_on_someone_else_is_not_ours_to_continue() {
    let (policy, _) = test_policy(vec![], "synthetic continuation");
    let run = |patch: Value| {
        let mut status = json!({
            "state":"error", "usage":{"steps":2}, "awaits":{"party":"caller","since_ms":0},
            "error":{"provider_code":"catalog_withdrawn","class":"transient"}
        });
        status
            .as_object_mut()
            .unwrap()
            .extend(patch.as_object().unwrap().clone());
        policy
            .full_run_status(
                "synthetic-session",
                "run",
                &serde_json::from_value(status).unwrap(),
            )
            .unwrap()
    };
    assert!(run(json!({})).withdrawal_cause().is_some());
    for other in [
        json!({"awaits":{"party":"runner","since_ms":0}}),
        json!({"awaits":null}),
        json!({"error":{"provider_code":"catalog_withdrawn","class":"permanent"}}),
        json!({"error":{"provider_code":"other","class":"transient"}}),
    ] {
        let run = run(other.clone());
        assert_eq!(run.withdrawal_cause(), None, "{other}");
        assert!(policy
            .stopped_turn(&send("sent"), &send("sent"), &delivered("run"), &run)
            .is_none());
    }
}

#[tokio::test]
async fn a_late_answer_about_an_older_send_leaves_the_newer_one_alone() {
    let (policy, _) = test_policy(vec![verified("A")], "synthetic continuation");
    let old = stopped(&policy, &send("original"), "first-run", 0);
    let mut hold = CatalogHold::new("hold".into(), old.clone(), 0);
    let check = policy.check_batch(&[&hold], None).await.unwrap();
    assert!(policy.apply_check(&mut hold, &check, CatalogSurface::Worker));
    let successor = send("successor");
    assert!(hold.bind_release_send(successor.clone()));
    let bound = hold.clone();
    assert!(!hold.reblock(old.clone(), "new".into(), 50));
    assert!(!hold.record_delivered_turn(&send("original"), &delivered("first-run")));
    assert!(!hold.abandon_unsent_claim(&send("original")));
    assert_eq!(hold, bound);

    assert!(hold.record_delivered_turn(&successor, &delivered("second-run")));
    let running = hold.clone();
    assert!(!hold.abandon_unsent_claim(&successor), "it was sent");
    let wrong_run = stopped(&policy, &successor, "third-run", 0);
    assert!(!hold.reblock(wrong_run, "new".into(), 60));
    assert!(!hold.reblock(old, "new".into(), 60));
    assert_eq!(hold, running);
}

#[test]
fn every_standard_text_can_be_sent() {
    let policy = CatalogPolicy::new(
        Arc::new(Script::default()),
        CatalogContinuationTexts::standard(),
    );
    for surface in [
        CatalogSurface::Head,
        CatalogSurface::Worker,
        CatalogSurface::Lane,
        CatalogSurface::Seat,
        CatalogSurface::Gather,
        CatalogSurface::Summary,
    ] {
        assert!(policy.continuation_text(surface).is_some(), "{surface:?}");
    }
}

#[tokio::test]
async fn a_missing_text_keeps_the_continuation_held() {
    let (policy, _) = test_policy(vec![verified("A")], " ");
    let mut hold = CatalogHold::new(
        "hold".into(),
        stopped(&policy, &send("original"), "run", 0),
        0,
    );
    let check = policy.check_batch(&[&hold], None).await.unwrap();
    policy.apply_check(&mut hold, &check, CatalogSurface::Lane);
    assert_eq!(hold.state(), CatalogHoldState::Waiting);
    assert!(!hold.bind_release_send(send("continuation")));
}

struct Gated(tokio::sync::mpsc::UnboundedSender<tokio::sync::oneshot::Sender<CatalogTrust>>);

impl CatalogTrustReader for Gated {
    fn read(&self) -> Pin<Box<dyn Future<Output = CatalogTrust> + Send + '_>> {
        Box::pin(async {
            let (reply, result) = tokio::sync::oneshot::channel();
            self.0.send(reply).unwrap();
            result.await.unwrap()
        })
    }
}

#[tokio::test]
async fn synthetic_due_batches_and_hint_burst_share_reads_even_if_a_waiter_cancels() {
    use futures_util::poll;

    let (starts, mut reads) = tokio::sync::mpsc::unbounded_channel();
    let clock = Arc::new(AtomicI64::new(30_000));
    let ticks = clock.clone();
    let policy = CatalogPolicy::with_clock(
        Arc::new(Gated(starts)),
        texts("synthetic continuation"),
        move || ticks.load(Ordering::SeqCst),
    );
    let early = CatalogHold::new("early".into(), direct(&policy, "send-a"), 0);
    let later = CatalogHold::new("later".into(), direct(&policy, "send-b"), 1);
    let hinted = CatalogHold::new("hinted".into(), direct(&policy, "send-c"), 100);
    let first = [&early];
    let mut due = Box::pin(policy.check_batch(&first, None));
    assert!(poll!(due.as_mut()).is_pending());
    let answer = reads.recv().await.unwrap();
    let mut peer = Box::pin(policy.check_batch(&first, None));
    assert!(poll!(peer.as_mut()).is_pending());
    drop(due);

    clock.store(30_001, Ordering::SeqCst);
    let hints = policy.subscribe_hints();
    policy.hint_changed();
    let batch = [&later, &hinted];
    let mut after_first_hint = Box::pin(policy.check_batch(&batch, *hints.borrow()));
    assert!(poll!(after_first_hint.as_mut()).is_pending());
    for _ in 0..10 {
        policy.hint_changed();
    }
    let latest = *hints.borrow();
    let mut after_burst = Box::pin(policy.check_batch(&batch, latest));
    assert!(poll!(after_burst.as_mut()).is_pending());
    assert!(reads.try_recv().is_err(), "one read in flight");
    answer.send(verified("old-answer")).unwrap();
    let old = peer.await.unwrap();
    assert_eq!(old.answer(), &verified("old-answer"));
    let mut later = later.clone();
    let mut hinted = hinted.clone();
    assert!(!policy.apply_check(&mut later, &old, CatalogSurface::Head));
    assert!(!policy.apply_check(&mut hinted, &old, CatalogSurface::Lane));

    let answer = reads.recv().await.unwrap();
    answer.send(CatalogTrust::Unavailable).unwrap();
    let check = after_burst.await.unwrap();
    assert_eq!(
        after_first_hint.await.unwrap().answer(),
        &CatalogTrust::Unavailable
    );
    assert!(policy.apply_check(&mut later, &check, CatalogSurface::Head));
    assert!(!policy.apply_check(&mut hinted, &check, CatalogSurface::Lane));
    assert_eq!(
        (later.state(), hinted.state()),
        (CatalogHoldState::Waiting, CatalogHoldState::Waiting)
    );
    assert_eq!(hinted.backoff_step(), 0);
    assert_eq!(hinted.next_check_at_ms(), Some(30_100));
    assert!(reads.try_recv().is_err(), "a burst adds only one read");

    // Both holds can later release from the same fresh read, at most once each.
    clock.store(later.next_check_at_ms().unwrap(), Ordering::SeqCst);
    let batch = [&later, &hinted];
    let mut release = Box::pin(policy.check_batch(&batch, None));
    assert!(poll!(release.as_mut()).is_pending());
    let answer = reads.recv().await.unwrap();
    policy.hint_changed();
    let mut hinted_release = Box::pin(policy.check_batch(&batch, *hints.borrow()));
    assert!(poll!(hinted_release.as_mut()).is_pending());
    answer.send(CatalogTrust::Unavailable).unwrap();
    assert_eq!(release.await.unwrap().answer(), &CatalogTrust::Unavailable);
    let answer = reads.recv().await.unwrap();
    answer.send(verified("verified-now")).unwrap();
    let check = hinted_release.await.unwrap();
    assert!(policy.apply_check(&mut later, &check, CatalogSurface::Head));
    assert!(policy.apply_check(&mut hinted, &check, CatalogSurface::Lane));
    assert!(!policy.apply_check(&mut later, &check, CatalogSurface::Head));
    assert!(!policy.apply_check(&mut hinted, &check, CatalogSurface::Lane));
}

/// Time spent in the withdrawal must not slow down the work once it is over.
#[tokio::test]
async fn a_refusal_right_after_new_trust_waits_a_minute_and_no_new_id() {
    let mut answers = vec![CatalogTrust::Withdrawn { id: "A".into() }; 6];
    answers.extend([verified("B"), verified("B"), verified("B")]);
    let (policy, clock) = test_policy(answers, "synthetic continuation");
    let mut hold = CatalogHold::new("hold".into(), direct(&policy, "send"), 0);
    while hold.state() == CatalogHoldState::Waiting {
        clock.store(hold.next_check_at_ms().unwrap(), Ordering::SeqCst);
        let check = policy.check_batch(&[&hold], None).await.unwrap();
        assert!(policy.apply_check(&mut hold, &check, CatalogSurface::Head));
    }
    // The file already says verified, but the runner still refuses.
    let mut waits = vec![];
    for _ in 0..2 {
        hold = round_trip(&hold);
        assert!(hold.bind_release_send(send("send")));
        let now = policy.now_ms();
        assert!(hold.reblock(direct(&policy, "send"), "unused".into(), now));
        let due = hold.next_check_at_ms().unwrap();
        waits.push(due - now);
        clock.store(due, Ordering::SeqCst);
        let check = policy.check_batch(&[&hold], None).await.unwrap();
        assert!(policy.apply_check(&mut hold, &check, CatalogSurface::Head));
        assert_eq!(hold.state(), CatalogHoldState::Released, "the same ID");
    }
    assert_eq!(waits, [60_000, 120_000]);
}

#[test]
fn without_a_trust_file_a_refusal_takes_no_hold() {
    let (policy, _) = test_policy(vec![CatalogTrust::Absent], "synthetic continuation");
    let body = subc_protocol::ErrorBody::new("catalog_withdrawn", "synthetic");
    assert!(!policy.takes_holds());
    assert!(!policy.observes_run_code(Some("catalog_withdrawn")));
    assert_eq!(policy.direct_session_send_error(&send("send"), &body), None);
    let error = mapped_module_error(OP_SESSION_SEND, body);
    assert_eq!(policy.direct_send_refusal(&send("send"), &error), None);
}

#[tokio::test]
async fn a_missing_trust_file_ends_a_wait_but_an_unreadable_one_does_not() {
    for answer in [CatalogTrust::Absent, CatalogTrust::Unavailable] {
        let (evidence, _) = test_policy(vec![], "synthetic continuation");
        let blocks = [
            direct(&evidence, "input"),
            stopped(&evidence, &send("turn"), "run", 1),
        ];
        for block in blocks {
            let (policy, clock) = test_policy(vec![answer.clone()], "synthetic continuation");
            let mut hold = CatalogHold::new("hold".into(), block, 0);
            clock.store(hold.next_check_at_ms().unwrap(), Ordering::SeqCst);
            let check = policy.check_batch(&[&hold], None).await.unwrap();
            assert!(policy.apply_check(&mut hold, &check, CatalogSurface::Seat));
            let expected = if answer == CatalogTrust::Absent {
                CatalogHoldState::Released
            } else {
                CatalogHoldState::Waiting
            };
            assert_eq!(hold.state(), expected, "{answer:?}, {:?}", hold.kind());
        }
    }
}

#[tokio::test]
async fn the_trust_file_is_read_as_the_model_catalog_writes_it() {
    const ID: &str = "0123456789abcdef0123456789abcdef";
    let dir = prefrontal_test_support::ScratchDir::new("catalog-trust-file");
    let path = dir.path().join("fusiform/catalog-trust.json");
    let file = CatalogTrustFile::in_data_dir(dir.path());
    assert!(file.is_missing());
    assert_eq!(file.read().await, CatalogTrust::Absent);

    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let record = |state: &str| {
        json!({"format":"cortexkit-catalog-trust/v1", "state":state, "id":ID,
            "since_ms":1, "key_list_seq":1, "reason":"test"})
        .to_string()
    };
    for (bytes, expected) in [
        (record("verified"), verified(ID)),
        (
            record("withdrawn"),
            CatalogTrust::Withdrawn { id: ID.into() },
        ),
        (
            record("first_release_pending"),
            CatalogTrust::FirstReleasePending,
        ),
        (record("added_later"), CatalogTrust::Unavailable),
        ("{".into(), CatalogTrust::Unavailable),
    ] {
        std::fs::write(&path, &bytes).unwrap();
        assert!(!file.is_missing());
        assert_eq!(file.read().await, expected, "{bytes}");
    }
}

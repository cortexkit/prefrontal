//! The unconfirmed-notice line: a delivery whose outcome is unknown leaves its
//! items `unconfirmed`, never re-sent, and the target's next DND-eligible
//! delivery carries one line naming them. These tests drive the real store
//! transactions, the module's scheduler and release driver, and a recording
//! adapter; receipts are applied through the store as an adapter would.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use cortexkit_role_agent_inbox::{
    post::{Attention, Content, Notice},
    read::ItemState,
};
use prefrontal_core_module::inbox::release::{
    render_release, NoQuietHours, ReleaseDriver, RELEASE_CAP_BYTES,
};
use prefrontal_core_module::inbox::render::{
    assemble_delivery, envelope_body, notice_line, prepare_items, EmptyTemplateCatalog,
    PreparedItem, RenderMode, BATCH_BOUND_BYTES, NOTICE_LINE_MAX_BYTES, NOTICE_LINE_MAX_NAMES,
};
use prefrontal_core_module::inbox::scheduler::{
    InboxAdapter, InboxObserver, InboxScheduler, NoFamilyRules, TargetActivity, TargetKind,
};
use prefrontal_core_store::{
    dev_descriptor, inbox::*, open_migrated_for_tests, AlfonsoCoreStore, ScratchDir,
};
use rusqlite::Connection;
use serde_json::Value;

const HEAD: &str = "head-a";
const T0: i64 = 1_000_000;
/// How a `created_at_ms` of `T0` renders in the line.
const T0_TEXT: &str = "1970-01-01T00:16:40Z";
const LINE_PREFIX: &str = "Earlier messages that may not have reached you";

fn head() -> InboxTarget {
    InboxTarget::Head(HEAD.into())
}

fn own_layer() -> DndLayerKey {
    DndLayerKey::AgentSelf(HEAD.into())
}

/// Runner activity is carried by its binding, not local observation.
struct Observer;

impl InboxObserver for Observer {
    fn observe(&self, _: &InboxTarget, _: &InboxResidence) -> Option<TargetActivity> {
        None
    }
}

/// Records attempts and retains the real runner wire request, so a
/// byte-identical resend is visible in the stored bytes and request.
#[derive(Default)]
struct Adapter {
    sent: Mutex<Vec<InboxAttempt>>,
    runner: Option<prefrontal_core_module::inbox::runner_head::RunnerHeadAdapter>,
}

impl InboxAdapter for Adapter {
    fn wire_request(&self, attempt: &InboxAttempt, bytes: &[u8]) -> Value {
        self.runner.as_ref().unwrap().wire_request(attempt, bytes)
    }
    fn send(&self, attempt: &InboxAttempt) {
        self.sent.lock().unwrap().push(attempt.clone());
    }
}

struct Fixture {
    store: Arc<AlfonsoCoreStore>,
    conn: Connection,
    _dir: ScratchDir,
    observer: Arc<Observer>,
    adapter: Arc<Adapter>,
}

impl Fixture {
    fn new() -> Self {
        let dir = ScratchDir::new("inbox-notice");
        let path = dir.join("store.sqlite");
        let store = Arc::new(
            open_migrated_for_tests(&dev_descriptor("inbox-notice", path.to_string_lossy()))
                .unwrap(),
        );
        let conn = Connection::open(path).unwrap();
        conn.execute("INSERT INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES('test-machine','local','local')", []).unwrap();
        super::runner_head_fixture::adopt(&store, HEAD, "session-a", dir.path().to_str().unwrap());
        store
            .record_runner_head_observation(
                &store.runner_head_binding(HEAD).unwrap().unwrap(),
                &prefrontal_core_store::runner_head::RunnerHeadObservation {
                    busy: Some(true),
                    ..Default::default()
                },
            )
            .unwrap();
        Self {
            store: store.clone(),
            conn,
            _dir: dir,
            observer: Arc::new(Observer),
            adapter: Arc::new(Adapter {
                runner: Some(
                    prefrontal_core_module::inbox::runner_head::RunnerHeadAdapter::new(
                        store.clone(),
                        Arc::new(super::runner_head_fixture::Runner::default()),
                    ),
                ),
                ..Default::default()
            }),
        }
    }

    fn scheduler(&self) -> InboxScheduler {
        let adapter: Arc<dyn InboxAdapter> = self.adapter.clone();
        InboxScheduler::new(
            Arc::clone(&self.store),
            self.observer.clone(),
            Arc::new(EmptyTemplateCatalog),
            Arc::new(NoFamilyRules),
        )
        .with_adapter(TargetKind::Head, RUNNER_HEAD_ADAPTER, adapter)
    }

    fn driver(&self) -> ReleaseDriver {
        let adapter: Arc<dyn InboxAdapter> = self.adapter.clone();
        ReleaseDriver::new(
            Arc::clone(&self.store),
            self.observer.clone(),
            Arc::new(EmptyTemplateCatalog),
            Arc::new(NoQuietHours),
        )
        .with_adapter(RUNNER_HEAD_ADAPTER, adapter)
    }

    fn post_as(
        &self,
        context: InboxContext,
        key: &str,
        body: &str,
        attention: Attention,
    ) -> String {
        self.post_as_at(context, key, body, attention, T0)
    }

    fn post_as_at(
        &self,
        context: InboxContext,
        key: &str,
        body: &str,
        attention: Attention,
        now: i64,
    ) -> String {
        self.store
            .inbox_insert(
                &context,
                &head(),
                &Notice::new(key, Content::text(body), attention),
                &[],
                now,
            )
            .unwrap()
            .unwrap()
            .item_id
            .unwrap()
    }

    fn post(&self, key: &str, attention: Attention) -> String {
        self.post_as(
            InboxContext::core("test", Attention::Wake),
            key,
            &format!("body of {key}"),
            attention,
        )
    }

    fn item(&self, id: &str) -> InboxItem {
        self.store.inbox_get(id).unwrap().unwrap()
    }

    fn sent(&self) -> Vec<InboxAttempt> {
        self.adapter.sent.lock().unwrap().clone()
    }

    fn attempt(&self, id: &str) -> InboxAttempt {
        self.store.inbox_attempt(id).unwrap().unwrap()
    }

    fn payload(attempt: &InboxAttempt) -> String {
        String::from_utf8(attempt.bytes.clone().unwrap()).unwrap()
    }

    /// One scheduler pass that must send exactly one new delivery; returns it.
    fn deliver(&self, now: i64) -> InboxAttempt {
        let before = self.sent().len();
        self.scheduler().run_pass(now).unwrap();
        let sent = self.sent();
        assert_eq!(sent.len(), before + 1, "the pass sends one delivery");
        sent.last().unwrap().clone()
    }

    fn receipt(&self, attempt: &InboxAttempt, outcome: ReceiptOutcome, now: i64) {
        self.store
            .inbox_receipt(&attempt.attempt_id, &outcome, now)
            .unwrap();
    }

    /// A delivery of `key` whose outcome is unknown, leaving it `unconfirmed`.
    fn unconfirmed(&self, key: &str, now: i64) -> (String, InboxAttempt) {
        let id = self.post(key, Attention::Wake);
        let attempt = self.deliver(now);
        self.receipt(&attempt, ReceiptOutcome::Unknown, now + 1);
        assert_eq!(self.item(&id).state, ItemState::Unconfirmed);
        (id, attempt)
    }

    /// The items an attempt's bytes named and froze, as the store recorded them.
    fn named_by(&self, attempt: &InboxAttempt) -> Vec<String> {
        self.conn
            .prepare(
                "SELECT item_id FROM inbox_attempt_notice WHERE attempt_id=?1 ORDER BY item_id",
            )
            .unwrap()
            .query_map([&attempt.attempt_id], |r| r.get(0))
            .unwrap()
            .collect::<rusqlite::Result<Vec<String>>>()
            .unwrap()
    }
}

fn line_count(payload: &str) -> usize {
    payload.matches(LINE_PREFIX).count()
}

/// The exact notice line for the `(source, item id)` pairs, then "and N more"
/// when `more` > 0.
fn expected_line(names: &[(&str, &str)], more: usize) -> String {
    let mut listed = names
        .iter()
        .map(|(source, id)| format!("{source} at {T0_TEXT} ({id})"))
        .collect::<Vec<_>>();
    if more > 0 {
        listed.push(format!("and {more} more"));
    }
    format!(
        "{LINE_PREFIX}: {}. Read one with inbox(action=\"read\", item_id=\"…\").\n</system-reminder>",
        listed.join(", ")
    )
}

#[test]
fn an_unknown_outcome_leaves_the_item_unconfirmed_and_it_is_never_resent() {
    let f = Fixture::new();
    let (x, first) = f.unconfirmed("x", T0);
    // A repeated unknown changes nothing, and later deliveries never carry x.
    f.receipt(&first, ReceiptOutcome::Unknown, T0 + 3);
    assert_eq!(f.item(&x).state, ItemState::Unconfirmed);
    for round in 1..=3_i64 {
        f.post(&format!("next-{round}"), Attention::Wake);
        let attempt = f.deliver(T0 + 10 * round);
        assert!(!Fixture::payload(&attempt).contains("body of x"));
        f.receipt(&attempt, ReceiptOutcome::Landed, T0 + 10 * round + 1);
    }
    f.scheduler().run_pass(T0 + 100).unwrap();
    let item = f.item(&x);
    assert_eq!(item.state, ItemState::Unconfirmed);
    assert_eq!(item.attempt_id.as_deref(), Some(first.attempt_id.as_str()));
    let sends_of_x = f
        .sent()
        .iter()
        .filter(|attempt| Fixture::payload(attempt).contains("body of x"))
        .count();
    assert_eq!(
        sends_of_x, 1,
        "the unconfirmed item went out once, never again"
    );
    assert_eq!(f.sent().len(), 4);
}

#[test]
fn a_runners_not_sent_answer_after_an_unknown_outcome_returns_the_item_once() {
    let f = Fixture::new();
    let (x, first) = f.unconfirmed("x", T0);
    // The runner later answers that it holds no record of the send, so the
    // item goes back to pending and the next delivery carries it.
    f.receipt(
        &first,
        ReceiptOutcome::Unsent(ReturnCause::Unblocked),
        T0 + 2,
    );
    assert_eq!(f.item(&x).state, ItemState::Pending);
    let resend = f.deliver(T0 + 10);
    assert!(Fixture::payload(&resend).contains("body of x"));
    f.receipt(&resend, ReceiptOutcome::Landed, T0 + 11);
    // A stray not-sent answer for the old attempt can't pull a delivered item back.
    f.receipt(
        &first,
        ReceiptOutcome::Unsent(ReturnCause::Unblocked),
        T0 + 12,
    );
    assert_ne!(f.item(&x).state, ItemState::Pending);
    let sends_of_x = f
        .sent()
        .iter()
        .filter(|attempt| Fixture::payload(attempt).contains("body of x"))
        .count();
    assert_eq!(
        sends_of_x, 2,
        "x went out once more, after the runner's answer"
    );
}

#[test]
fn twenty_unconfirmed_items_give_one_line_of_eight_names_and_each_is_named_once() {
    assert_eq!(NOTICE_LINE_MAX_NAMES, 8);
    let f = Fixture::new();
    let sources = (1..=20).map(|i| format!("src-{i:02}")).collect::<Vec<_>>();
    let ids = sources
        .iter()
        .map(|source| {
            f.post_as(
                InboxContext::core(source, Attention::Wake),
                source,
                &format!("body of {source}"),
                Attention::Wake,
            )
        })
        .collect::<Vec<_>>();
    let batch = f.deliver(T0);
    f.receipt(&batch, ReceiptOutcome::Unknown, T0 + 1);
    for id in &ids {
        let item = f.item(id);
        assert_eq!(item.state, ItemState::Unconfirmed);
        assert_eq!(item.notice_state, "unnamed");
    }

    // Each carrier names the next eight oldest, and its landing names them for
    // good, so the following carrier moves on to the rest.
    for (round, (range, more)) in [(0..8, 12), (8..16, 4), (16..20, 0)]
        .into_iter()
        .enumerate()
    {
        let now = T0 + 10 * (round as i64 + 1);
        f.post(&format!("carrier-{round}"), Attention::Wake);
        let carrier = f.deliver(now);
        let payload = Fixture::payload(&carrier);
        let named = sources[range.clone()]
            .iter()
            .zip(&ids[range.clone()])
            .map(|(source, id)| (source.as_str(), id.as_str()))
            .collect::<Vec<_>>();
        let line = expected_line(&named, more);
        assert!(line.len() <= NOTICE_LINE_MAX_BYTES, "{} bytes", line.len());
        assert_eq!(line_count(&payload), 1, "one line per delivery");
        assert!(payload.ends_with(&line), "{payload}");
        let mut frozen = ids[range.clone()].to_vec();
        frozen.sort();
        assert_eq!(f.named_by(&carrier), frozen);
        for id in &ids[range.clone()] {
            assert_eq!(f.item(id).notice_state, "frozen");
        }
        f.receipt(&carrier, ReceiptOutcome::Landed, now + 1);
        for id in &ids[range] {
            assert_eq!(f.item(id).notice_state, "named");
            assert_eq!(f.item(id).state, ItemState::Unconfirmed);
        }
    }
    f.post("after", Attention::Wake);
    let after = f.deliver(T0 + 100);
    assert_eq!(line_count(&Fixture::payload(&after)), 0);
    let per_item = f
        .conn
        .prepare("SELECT item_id,count(*) FROM inbox_attempt_notice GROUP BY item_id")
        .unwrap()
        .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)))
        .unwrap()
        .collect::<rusqlite::Result<HashMap<_, _>>>()
        .unwrap();
    assert_eq!(per_item.len(), 20);
    assert!(
        ids.iter().all(|id| per_item.get(id) == Some(&1)),
        "{per_item:?}"
    );
}

#[test]
fn an_unsent_or_unknown_carrier_returns_its_frozen_items_and_the_next_delivery_names_them() {
    let f = Fixture::new();
    let (x, _) = f.unconfirmed("x", T0);
    let one = expected_line(&[("test", &x)], 0);
    let t1 = f.post("t1", Attention::Wake);
    let c1 = f.deliver(T0 + 10);
    assert!(Fixture::payload(&c1).ends_with(&one));
    assert_eq!(f.item(&x).notice_state, "frozen");
    assert_eq!(
        f.item(&x).notice_attempt_id.as_deref(),
        Some(c1.attempt_id.as_str())
    );

    // Proven not sent: the line goes back to the pool with the carrier's item.
    f.receipt(&c1, ReceiptOutcome::Unsent(ReturnCause::Unblocked), T0 + 11);
    assert_eq!(f.item(&x).notice_state, "unnamed");
    assert_eq!(f.item(&x).notice_attempt_id, None);
    assert_eq!(f.item(&t1).state, ItemState::Pending);
    let c2 = f.deliver(T0 + 20);
    let payload = Fixture::payload(&c2);
    assert!(payload.contains("body of t1") && payload.ends_with(&one));
    assert_eq!(f.named_by(&c2), vec![x.clone()]);

    // Unknown: the carrier's own item becomes unconfirmed as well, and the
    // next delivery names both.
    f.receipt(&c2, ReceiptOutcome::Unknown, T0 + 21);
    assert_eq!(f.item(&x).notice_state, "unnamed");
    assert_eq!(f.item(&t1).state, ItemState::Unconfirmed);
    assert_eq!(f.item(&t1).notice_state, "unnamed");
    f.post("t2", Attention::Wake);
    let c3 = f.deliver(T0 + 30);
    assert!(Fixture::payload(&c3).ends_with(&expected_line(&[("test", &x), ("test", &t1)], 0)));
    let mut both = vec![x.clone(), t1.clone()];
    both.sort();
    assert_eq!(f.named_by(&c3), both);
    f.receipt(&c3, ReceiptOutcome::Landed, T0 + 31);
    assert_eq!(f.item(&x).notice_state, "named");
    assert_eq!(f.item(&t1).notice_state, "named");
    f.post("t3", Attention::Wake);
    assert_eq!(line_count(&Fixture::payload(&f.deliver(T0 + 40))), 0);
}

#[test]
fn an_abandoned_carrier_returns_its_frozen_items_to_the_next_delivery() {
    let f = Fixture::new();
    let (x, _) = f.unconfirmed("x", T0);
    let one = expected_line(&[("test", &x)], 0);
    f.store
        .inbox_dnd_set(&own_layer(), T0 + 600_000, T0 + 10)
        .unwrap()
        .unwrap();
    f.post("held", Attention::Wake);
    f.store.inbox_dnd_clear(&own_layer(), T0 + 20).unwrap();
    let record = f
        .store
        .inbox_open_releases()
        .unwrap()
        .pop()
        .expect("the episode end opened a release record");
    let driver = f.driver();
    let claimed = driver
        .claim(&record, T0 + 30)
        .unwrap()
        .expect("the release is claimed");
    let ready = driver
        .commit(claimed, T0 + 30)
        .unwrap()
        .expect("the release bytes commit");
    assert_eq!(ready.phase, AttemptPhase::Ready);
    assert!(Fixture::payload(&ready).ends_with(&one));
    assert_eq!(f.item(&x).notice_state, "frozen");

    // A layer set before the wire call abandons the release attempt.
    f.store
        .inbox_dnd_set(&own_layer(), T0 + 600_000, T0 + 40)
        .unwrap()
        .unwrap();
    assert_eq!(f.attempt(&ready.attempt_id).phase, AttemptPhase::Abandoned);
    assert_eq!(f.item(&x).notice_state, "unnamed");
    assert_eq!(f.item(&x).notice_attempt_id, None);
    assert_eq!(f.sent().len(), 1, "the abandoned release made no wire call");

    f.store.inbox_dnd_clear(&own_layer(), T0 + 50).unwrap();
    assert_eq!(f.driver().run_pass(T0 + 60).unwrap().sent, 1);
    let release = f.sent().last().unwrap().clone();
    assert_ne!(release.attempt_id, ready.attempt_id);
    let payload = Fixture::payload(&release);
    assert!(payload.contains("body of held") && payload.ends_with(&one));
    assert_eq!(f.named_by(&release), vec![x]);
}

#[test]
fn a_late_landing_of_an_earlier_carrier_keeps_its_items_named_after_the_later_carrier_returns_unsent(
) {
    let f = Fixture::new();
    let (x, _) = f.unconfirmed("x", T0);
    // C1 carries the line naming x and ends unknown.
    let y = f.post("y", Attention::Wake);
    let c1 = f.deliver(T0 + 10);
    assert_eq!(f.named_by(&c1), vec![x.clone()]);
    f.receipt(&c1, ReceiptOutcome::Unknown, T0 + 11);
    assert_eq!(f.item(&x).notice_state, "unnamed");
    assert_eq!(f.item(&y).state, ItemState::Unconfirmed);

    // C2 freezes the same item (and C1's own unconfirmed item).
    let z = f.post("z", Attention::Wake);
    let c2 = f.deliver(T0 + 20);
    let mut frozen = vec![x.clone(), y.clone()];
    frozen.sort();
    assert_eq!(f.named_by(&c2), frozen);
    assert_eq!(
        f.item(&x).notice_attempt_id.as_deref(),
        Some(c2.attempt_id.as_str())
    );

    // C1 lands late, then C2 returns unsent.
    f.receipt(&c1, ReceiptOutcome::Landed, T0 + 21);
    assert_eq!(f.item(&x).notice_state, "named");
    assert_eq!(f.item(&y).state, ItemState::Landed);
    f.receipt(&c2, ReceiptOutcome::Unsent(ReturnCause::Unblocked), T0 + 22);
    assert_eq!(f.item(&x).notice_state, "named");
    assert_eq!(f.item(&x).state, ItemState::Unconfirmed);
    assert_eq!(f.item(&y).notice_state, "named");
    assert_eq!(f.item(&z).state, ItemState::Pending);

    let next = f.deliver(T0 + 30);
    let payload = Fixture::payload(&next);
    assert!(payload.contains("body of z"));
    assert_eq!(line_count(&payload), 0, "{payload}");
    assert!(f.named_by(&next).is_empty());
}

#[test]
fn a_late_landing_after_the_line_is_frozen_leaves_the_queued_bytes_unchanged() {
    let f = Fixture::new();
    let (x, c0) = f.unconfirmed("x", T0);
    let t1 = f.post("t1", Attention::Wake);
    let c1 = f.deliver(T0 + 10);
    let before = f.attempt(&c1.attempt_id);
    assert_eq!(before.phase, AttemptPhase::Sending);
    assert!(Fixture::payload(&before).ends_with(&expected_line(&[("test", &x)], 0)));
    assert_eq!(f.item(&x).notice_state, "frozen");

    // The item's own earlier delivery lands while the carrier is queued.
    f.receipt(&c0, ReceiptOutcome::Landed, T0 + 11);
    assert_eq!(f.item(&x).state, ItemState::Landed);
    assert_eq!(f.item(&x).notice_state, "named");
    let after = f.attempt(&c1.attempt_id);
    assert_eq!(after.phase, AttemptPhase::Sending);
    assert_eq!(after.send_id, before.send_id);
    assert_eq!(after.bytes, before.bytes);
    assert_eq!(after.bytes_hash, before.bytes_hash);
    // A resend under the same send_id presents this stored request, so it is
    // byte-identical to the first send.
    assert_eq!(after.wire_request, before.wire_request);
    assert_eq!(after.wire_request, c1.wire_request);

    // The carrier then returns unsent: the landed item is not offered again.
    f.receipt(&c1, ReceiptOutcome::Unsent(ReturnCause::Unblocked), T0 + 12);
    assert_eq!(f.item(&x).notice_state, "named");
    assert_eq!(f.item(&t1).state, ItemState::Pending);
    let next = f.deliver(T0 + 20);
    let payload = Fixture::payload(&next);
    assert!(payload.contains("body of t1"));
    assert_eq!(line_count(&payload), 0, "{payload}");
}

#[test]
fn a_late_landing_after_the_line_landed_does_not_bring_it_back() {
    let f = Fixture::new();
    let (x, c0) = f.unconfirmed("x", T0);
    f.post("t1", Attention::Wake);
    let c1 = f.deliver(T0 + 10);
    assert_eq!(f.named_by(&c1), vec![x.clone()]);
    f.receipt(&c1, ReceiptOutcome::Landed, T0 + 11);
    assert_eq!(f.item(&x).notice_state, "named");

    // Stale receipts for the landed carrier never reset its names.
    f.receipt(&c1, ReceiptOutcome::Unknown, T0 + 12);
    f.receipt(&c1, ReceiptOutcome::Unsent(ReturnCause::Unblocked), T0 + 13);
    assert_eq!(f.item(&x).notice_state, "named");
    f.receipt(&c0, ReceiptOutcome::Landed, T0 + 14);
    assert_eq!(f.item(&x).state, ItemState::Landed);
    assert_eq!(f.item(&x).notice_state, "named");

    let t2 = f.post("t2", Attention::Wake);
    let c2 = f.deliver(T0 + 20);
    assert_eq!(line_count(&Fixture::payload(&c2)), 0);

    // Control: a new unknown outcome is still named by the next delivery,
    // and only that item is.
    f.receipt(&c2, ReceiptOutcome::Unknown, T0 + 21);
    f.post("t3", Attention::Wake);
    let c3 = f.deliver(T0 + 30);
    assert!(Fixture::payload(&c3).ends_with(&expected_line(&[("test", &t2)], 0)));
    assert_eq!(f.named_by(&c3), vec![t2]);
}

/// A wake item and two ride items whose merged rendering fills the 16 KiB
/// batching bound exactly.
fn backlog_at_the_bound(f: &Fixture) -> [String; 3] {
    let context = || InboxContext::core("test", Attention::Wake);
    let rendered = |items: &[InboxItem]| {
        let prepared = prepare_items(
            &f.store,
            items,
            &[],
            RenderMode::Idle,
            &EmptyTemplateCatalog,
        )
        .unwrap();
        let parts = items
            .iter()
            .map(|item| prepared[&item.item_id].as_ref().unwrap())
            .collect::<Vec<_>>();
        assemble_delivery(&parts, RenderMode::Idle, &EmptyTemplateCatalog, None, None).len()
    };
    let a = f.post("a", Attention::Wake);
    let b = f.post_as(context(), "b", &"b".repeat(8000), Attention::Ride);
    let mut probe = f.item(&b);
    probe.item_id = "sizing-probe".into();
    probe.notice.content = Content::text("");
    let c_len = BATCH_BOUND_BYTES - rendered(&[f.item(&a), f.item(&b), probe]);
    let c = f.post_as(context(), "c", &"c".repeat(c_len), Attention::Ride);
    assert_eq!(
        rendered(&[f.item(&a), f.item(&b), f.item(&c)]),
        BATCH_BOUND_BYTES
    );
    [a, b, c]
}

#[test]
fn the_notice_line_counts_toward_the_16_kib_batching_bound() {
    // Control: with no unnamed item the backlog fills the bound and goes out whole.
    let f = Fixture::new();
    f.post("x", Attention::Wake);
    let warmup = f.deliver(T0);
    f.receipt(&warmup, ReceiptOutcome::Landed, T0 + 1);
    let [a, b, c] = backlog_at_the_bound(&f);
    let whole = f.deliver(T0 + 10);
    let payload = Fixture::payload(&whole);
    assert_eq!(payload.len(), BATCH_BOUND_BYTES);
    assert_eq!(line_count(&payload), 0);
    for id in [&a, &b, &c] {
        assert_eq!(
            f.item(id).attempt_id.as_deref(),
            Some(whole.attempt_id.as_str())
        );
    }

    // With the line, the same backlog no longer fits: the last item waits.
    let f = Fixture::new();
    let (x, _) = f.unconfirmed("x", T0);
    let [a, b, c] = backlog_at_the_bound(&f);
    let first = f.deliver(T0 + 10);
    let payload = Fixture::payload(&first);
    assert!(
        payload.len() <= BATCH_BOUND_BYTES,
        "{} bytes",
        payload.len()
    );
    assert!(payload.ends_with(&expected_line(&[("test", &x)], 0)));
    assert_eq!(f.named_by(&first), vec![x]);
    for id in [&a, &b] {
        assert_eq!(
            f.item(id).attempt_id.as_deref(),
            Some(first.attempt_id.as_str())
        );
    }
    assert_eq!(f.item(&c).state, ItemState::Pending);
    f.receipt(&first, ReceiptOutcome::Landed, T0 + 11);
    f.post("d", Attention::Wake);
    let second = f.deliver(T0 + 20);
    let payload = Fixture::payload(&second);
    assert!(payload.contains(&"c".repeat(1000)) && payload.contains("body of d"));
    assert_eq!(line_count(&payload), 0);
}

#[test]
fn the_notice_line_counts_toward_the_8_kib_release_cap() {
    let f = Fixture::new();
    let (x, _) = f.unconfirmed("x", T0);
    let line = notice_line(
        &f.store
            .inbox_unnamed_unconfirmed(&head(), NOTICE_LINE_MAX_NAMES)
            .unwrap(),
        &head(),
    )
    .expect("a line names the unconfirmed item");
    assert!(line.text.len() <= NOTICE_LINE_MAX_BYTES);

    // Size a wake body that fills the release cap exactly when it is the only
    // member and no notice line is carried. The probe treats the member as
    // arriving during DND, so post both wake items during their DND episodes.
    let stand_in = f.item(&x);
    let prepared = PreparedItem::prepare(
        &stand_in,
        None,
        RenderMode::Idle,
        &EmptyTemplateCatalog,
        None,
    )
    .unwrap();
    let probe = render_release(
        std::slice::from_ref(&stand_in),
        &HashMap::from([(x.clone(), Some(prepared))]),
        None,
        None,
        &EmptyTemplateCatalog,
    );
    assert_eq!(probe.full, vec![x.clone()]);
    let overhead = probe.bytes.len() - "body of x".len();
    let body = "w".repeat(RELEASE_CAP_BYTES - overhead);
    let classification = |attempt: &InboxAttempt, item: &str| -> String {
        f.conn
            .query_row(
                "SELECT classification FROM inbox_attempt_member WHERE attempt_id=?1 AND item_id=?2",
                rusqlite::params![attempt.attempt_id, item],
                |r| r.get(0),
            )
            .unwrap()
    };
    let release = |key: &str, start: i64| -> (String, InboxAttempt) {
        f.store
            .inbox_dnd_set(&own_layer(), start + 600_000, start)
            .unwrap()
            .unwrap();
        let id = f.post_as_at(
            InboxContext::core("test", Attention::Wake),
            key,
            &body,
            Attention::Wake,
            start + 1,
        );
        f.store.inbox_dnd_clear(&own_layer(), start + 10).unwrap();
        assert_eq!(f.driver().run_pass(start + 20).unwrap().sent, 1);
        (id, f.sent().last().unwrap().clone())
    };

    // With the line reserved, the body no longer fits and is only counted.
    let (w1, first) = release("w1", T0 + 10);
    let payload = Fixture::payload(&first);
    assert!(
        payload.len() <= RELEASE_CAP_BYTES,
        "{} bytes",
        payload.len()
    );
    assert!(payload.ends_with(&format!(
        "{}\n</system-reminder>",
        envelope_body(&line.text)
    )));
    assert!(!payload.contains(&body));
    assert_eq!(classification(&first, &w1), "counted_only");
    f.receipt(&first, ReceiptOutcome::Landed, T0 + 31);
    assert_eq!(f.item(&w1).landing_kind.as_deref(), Some("summary"));
    assert_eq!(f.item(&x).notice_state, "named");

    // Control: once the item is named, the same body fills the cap exactly.
    let (w2, second) = release("w2", T0 + 100);
    let payload = Fixture::payload(&second);
    assert_eq!(payload.len(), RELEASE_CAP_BYTES);
    assert_eq!(line_count(&payload), 0);
    assert!(payload.contains(&body));
    assert_eq!(classification(&second, &w2), "body");
}

use crate::bus::broca_run_events::consume_one;
use crate::bus::broca_run_events::decode_notice;
use crate::bus::broca_run_events::event_key;
use crate::bus::broca_run_events::legacy_session_ref_for;
use crate::bus::broca_run_events::lower_hex;
use crate::bus::broca_run_events::session_ref_for;
use crate::bus::broca_run_events::BrocaEvent;
use crate::bus::broca_run_events::BrocaRunEvents;
use crate::bus::broca_run_events::RunEventKind;
use crate::bus::broca_run_events::RunEventNotice;
use crate::bus::broca_run_events::RunWaiter;
use crate::bus::broca_run_events::SkippedNotice;
use crate::bus::broca_run_events::WakeReason;
use crate::bus::broca_run_events::DETACHED_POLL;
use crate::bus::broca_run_events::EVENT_STATUS_BACKSTOP;
use crate::bus::broca_run_events::KINDS;
use crate::bus::broca_run_events::LEGACY_POLL;
use crate::bus::broca_run_events::LIVE_SILENT_POLL;
use crate::bus::broca_run_events::PUBLISHER_LIVE_WINDOW;
use crate::bus::broca_run_events::SILENT_GRACE;
use crate::bus::broca_run_events::SILENT_POLL;
use crate::bus::broca_run_events::SKIPPED_KIND;
use crate::bus::broca_run_events::WORKER_EVENT_SILENCE;
use cortexkit_bus_inmemory::{InMemoryBus, InMemoryConfig, InMemoryStreamCursor};
use cortexkit_bus_naming::AccountNames;
use cortexkit_bus_trait::Message;
use cortexkit_bus_trait::StreamCursor;
use cortexkit_bus_trait::{
    BusResult, ContentDigest, DurableOwner, Headers, Stream, StreamDelivery,
};
use serde_json::json;
use serde_json::Value;
use sha2::Digest;
use sha2::Sha256;
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;

const OWNER: DurableOwner<'_> = DurableOwner::Module(prefrontal_core::MODULE_ID);
const EPOCH: &str = "lineage-golden";

/// Broca's goldens, copied byte for byte (see test-vectors/broca-run-events-v1/PROVENANCE).
const GOLDENS: [(&str, &[u8]); 7] = [
    (
        "bus_event.started.json",
        include_bytes!("../../../../../test-vectors/broca-run-events-v1/bus_event.started.json"),
    ),
    (
        "bus_event.paused.json",
        include_bytes!("../../../../../test-vectors/broca-run-events-v1/bus_event.paused.json"),
    ),
    (
        "bus_event.ended.completed.json",
        include_bytes!(
            "../../../../../test-vectors/broca-run-events-v1/bus_event.ended.completed.json"
        ),
    ),
    (
        "bus_event.ended.interrupted.json",
        include_bytes!(
            "../../../../../test-vectors/broca-run-events-v1/bus_event.ended.interrupted.json"
        ),
    ),
    (
        "bus_event.steer_consumed.json",
        include_bytes!(
            "../../../../../test-vectors/broca-run-events-v1/bus_event.steer_consumed.json"
        ),
    ),
    (
        "bus_event.progress.json",
        include_bytes!("../../../../../test-vectors/broca-run-events-v1/bus_event.progress.json"),
    ),
    (
        "bus_event.get.reply.json",
        include_bytes!("../../../../../test-vectors/broca-run-events-v1/bus_event.get.reply.json"),
    ),
];
const SHA256SUMS: &str = include_str!("../../../../../test-vectors/broca-run-events-v1/SHA256SUMS");

fn golden(name: &str) -> &'static [u8] {
    GOLDENS
        .iter()
        .find(|(file, _)| *file == name)
        .map(|(_, bytes)| *bytes)
        .expect("a pinned golden")
}

fn account() -> AccountNames {
    AccountNames::derive("box_test").unwrap()
}

fn kind_of(file: &str) -> RunEventKind {
    let name = file.trim_start_matches("bus_event.");
    KINDS
        .into_iter()
        .find(|kind| {
            let event = kind.name().trim_start_matches("run.");
            name.starts_with(&format!("{event}."))
        })
        .expect("a run event golden")
}

/// The message Broca's publisher sends for a body: headers and id derived from
/// the body exactly as broca-store's bus_events.rs builds them.
fn message_for(kind: RunEventKind, body: &[u8], epoch: &str) -> Message {
    let value: Value = serde_json::from_slice(body).unwrap();
    let subject = account().event_subject("broca", kind.name(), 1).unwrap();
    let run_id = value["run_id"].as_str().unwrap().to_owned();
    let seq = value["seq"].as_u64().unwrap();
    let observation = (kind == RunEventKind::Progress).then(|| value["at_ms"].as_u64().unwrap());
    Message {
        id: event_key(epoch, &run_id, seq, &subject, observation),
        digest: ContentDigest::of_bytes(body),
        headers: Headers::from([
            ("kind".into(), kind.name().into()),
            ("run_id".into(), run_id),
            (
                "session_ref".into(),
                value["session_ref"].as_str().unwrap().into(),
            ),
            ("epoch".into(), epoch.into()),
            ("seq".into(), seq.to_string()),
        ]),
        subject,
    }
}

fn event(kind: RunEventKind, run_id: &str, seq: u64, session_ref: &str, epoch: &str) -> Message {
    let body = format!(
        r#"{{"at_ms":{},"run_id":"{run_id}","seq":{seq},"session_ref":"{session_ref}","v":1}}"#,
        1_700_000_000_000u64 + seq
    );
    message_for(kind, body.as_bytes(), epoch)
}

fn notice(message: &Message) -> RunEventNotice {
    match decode_notice(message, &account()).unwrap().unwrap() {
        BrocaEvent::Run(notice) => notice,
        other => panic!("not a run event: {other:?}"),
    }
}

const SESSION: &str = "0123456789abcdef0123456789abcdef";

#[test]
fn signed_reasoning_cause_bus_reader_is_header_only() {
    let original = event(RunEventKind::Ended, "sample", 6, SESSION, EPOCH);
    let expected = notice(&original);
    for &(name, bytes) in crate::broca_run_error_cause_samples::STATUS
        .iter()
        .chain(crate::broca_run_error_cause_samples::RESULT)
        .chain(crate::broca_run_error_cause_samples::SUBSCRIBE_ERROR)
    {
        // Bus notices carry only identity headers and a digest, never an error body.
        let mut message = original.clone();
        message.digest = ContentDigest::of_bytes(bytes);
        assert_eq!(notice(&message), expected, "{name}");
    }
}

#[test]
fn broca_service_tier_notice_bodies_do_not_change_header_decoding() {
    for &(name, bytes) in &GOLDENS[..6] {
        let kind = kind_of(name);
        let expected = notice(&message_for(kind, bytes, EPOCH));
        for tier in ["fast", "ultrafast"] {
            let mut body: Value = serde_json::from_slice(bytes).unwrap();
            body["service_tier"] = json!(tier);
            let bytes = serde_json::to_vec(&body).unwrap();
            let message = message_for(kind, &bytes, EPOCH);
            assert_eq!(notice(&message), expected, "{name}: {tier}");
        }
    }
}

#[test]
fn broca_0_7_event_bodies_claim_checks_and_identity_headers() {
    use crate::broca_0_7_samples::{bytes, reply, SESSION_REF};
    for (rpc, body, key) in [
        (
            "run.event.get.json",
            "run.event.json",
            "95d30124d5ad4ae7eb87a7f2e2be7facb22b0c84ae44e56e30b9134c2f515254",
        ),
        (
            "run.skipped.get.json",
            "run.skipped.json",
            "109a3cbb2eee4153bdac28b3854eaf2639a4deff08df37707464ea9a1bdaa7f1",
        ),
    ] {
        let result = reply(rpc);
        assert_eq!(result["state"], "found");
        assert_eq!(result["jcs"].as_str().unwrap().as_bytes(), bytes(body));
        assert_eq!(result["event_key"], key);
    }
    let message = message_for(RunEventKind::Started, bytes("run.event.json"), EPOCH);
    let decoded = notice(&message);
    assert_eq!(decoded.session_ref, SESSION_REF);
    assert_eq!(decoded.run_id, "run-sid-WCRLzo6xKCk7Sa3UTeCSq4");
    assert_eq!(decoded.seq, 1);
    let skipped = Message {
        subject: account().event_subject("broca", SKIPPED_KIND, 1).unwrap(),
        id: reply("run.skipped.get.json")["event_key"]
            .as_str()
            .unwrap()
            .into(),
        digest: ContentDigest::of_bytes(bytes("run.skipped.json")),
        headers: Headers::from([
            ("kind".into(), SKIPPED_KIND.into()),
            ("epoch".into(), EPOCH.into()),
            ("session_ref".into(), SESSION_REF.into()),
            ("seq".into(), "11".into()),
        ]),
    };
    assert!(matches!(decode_notice(&skipped, &account()).unwrap(),
        Some(BrocaEvent::Skipped(SkippedNotice { session_ref, seq: 11, .. })) if session_ref == SESSION_REF));
}

#[test]
fn broca_0_7_v2_derivation_matches_capture_and_queued_v1_headers_still_match() {
    use crate::broca_0_7_samples::{bytes, SESSION_REF};
    assert_eq!(crate::session_ref::broca("runner", "delivery"), SESSION_REF);
    let root = Path::new("/synthetic/queued-v1");
    let current = session_ref_for(root, "delivery");
    let old = legacy_session_ref_for(root, "delivery");
    assert_ne!(current, old);
    let mut queued: Value = serde_json::from_slice(bytes("run.event.json")).unwrap();
    queued["session_ref"] = json!(old);
    let message = message_for(
        RunEventKind::Started,
        &serde_json::to_vec(&queued).unwrap(),
        EPOCH,
    );
    assert_eq!(notice(&message).session_ref, current);
    assert_eq!(message.headers["session_ref"], old);
    assert_eq!(queued["session_ref"], old);
    assert_eq!(
        session_ref_for(Path::new("/synthetic/another-root"), "delivery"),
        current
    );
}

fn bus() -> InMemoryBus {
    InMemoryBus::new(
        InMemoryConfig::default()
            .with_durable(OWNER)
            .with_deduplication_window(Duration::ZERO),
    )
}

async fn publish(bus: &InMemoryBus, message: &Message) {
    let _ = bus
        .publish(
            &message.subject,
            &message.id,
            message.digest,
            message.headers.clone(),
        )
        .await
        .unwrap();
}

/// Records how each delivery was settled and checks, at the ack, that the event
/// was already recorded.
struct Cursor {
    inner: InMemoryStreamCursor,
    hub: Arc<BrocaRunEvents>,
    acks: usize,
    terms: Vec<String>,
}

#[async_trait::async_trait]
impl StreamCursor for Cursor {
    async fn next(&mut self) -> BusResult<Option<StreamDelivery>> {
        self.inner.next().await
    }
    async fn ack(&mut self) -> BusResult<()> {
        let applied = self.hub.health()["applied"].as_u64().unwrap();
        let ignored = self.hub.health()["ignored"].as_u64().unwrap();
        assert!(
            applied + ignored + self.hub.health()["duplicates"].as_u64().unwrap()
                > self.acks as u64,
            "the ack precedes recording the event"
        );
        self.acks += 1;
        self.inner.ack().await
    }
    async fn nak(&mut self, delay: Duration) -> BusResult<()> {
        self.inner.nak(delay).await
    }
    async fn term(&mut self, reason: Option<&str>) -> BusResult<()> {
        self.terms.push(reason.unwrap_or_default().to_owned());
        self.inner.term(reason).await
    }
    async fn in_progress(&mut self) -> BusResult<()> {
        self.inner.in_progress().await
    }
}

async fn cursor(bus: &InMemoryBus, hub: &Arc<BrocaRunEvents>) -> Cursor {
    Cursor {
        inner: bus.consumer(OWNER).await.unwrap(),
        hub: Arc::clone(hub),
        acks: 0,
        terms: vec![],
    }
}

fn hub() -> Arc<BrocaRunEvents> {
    Arc::new(BrocaRunEvents::default())
}

#[tokio::test]
async fn thalamus_send_awaits_drain_notices_are_not_run_or_delivery_evidence() {
    let notices = [
        (
            "pending",
            include_bytes!(
                "../../../tests/fixtures/thalamus-send-awaits-drain-v1/send-state-added.json"
            )
            .as_slice(),
            include_bytes!(
                "../../../../../test-vectors/broca-ordered-refusal-v1/3a.send_state_pending.json"
            )
            .as_slice(),
        ),
        (
            "active",
            include_bytes!(
                "../../../tests/fixtures/thalamus-send-awaits-drain-v1/send-state-cleared.json"
            )
            .as_slice(),
            include_bytes!(
                "../../../../../test-vectors/broca-ordered-refusal-v1/3b.send_state_finished.json"
            )
            .as_slice(),
        ),
    ];
    let hub = hub();
    hub.attached();
    let bus = bus();
    let account = account();
    let filter = crate::bus::event_cursor::core_event_filter(&account).unwrap();
    let mut cursor = filter
        .clone()
        .check_cursor(bus.consumer(OWNER).await.unwrap());
    for (state, thalamus, broca) in notices {
        let body: Value = serde_json::from_slice(thalamus).unwrap();
        assert_eq!(body["state"], state);
        assert_eq!(body["send_id"], "during-update");
        assert!(body.get("send_awaits").is_none());
        let broca: Value = serde_json::from_slice(broca).unwrap();
        for (runner, bytes) in [
            ("thalamus-harness", thalamus),
            ("broca", broca["body"].as_str().unwrap().as_bytes()),
        ] {
            let notice: Value = serde_json::from_slice(bytes).unwrap();
            let waiter = hub.register(notice["session_ref"].as_str().unwrap().into());
            for reader in [
                prefrontal_core::LEGACY_MODULE_ID,
                prefrontal_core::MODULE_ID,
            ] {
                let subject = account
                    .event_subject_with_reader(runner, "send_state", 1, reader)
                    .unwrap();
                // Thalamus notices are filtered before dispatch. Broca notices
                // that pass the subject filter are ignored by the run-event reader.
                let admitted = filter.accepts(&subject);
                if runner == "thalamus-harness" {
                    assert!(!admitted, "{subject}");
                }
                let message = Message {
                    id: format!("{runner}-{state}-{reader}"),
                    digest: ContentDigest::of_bytes(bytes),
                    headers: Headers::default(),
                    subject,
                };
                publish(&bus, &message).await;
                let ignored = hub.health()["ignored"].as_u64().unwrap();
                assert_eq!(
                    consume_one(&mut cursor, &hub, &account).await.unwrap(),
                    admitted
                );
                assert_eq!(hub.health()["ignored"], ignored + u64::from(admitted));
                assert_eq!(ready(&waiter).await, None, "{runner} {state} {reader}");
            }
        }
    }
    assert_eq!(hub.health()["applied"], 0);
}

#[tokio::test]
async fn broca_run_events_act_only_on_broadcasts_or_core_reader_subjects() {
    for (reader, applied, ignored) in [
        (None, 1, 0),
        (Some(prefrontal_core::MODULE_ID), 1, 0),
        (Some("broca"), 0, 1),
    ] {
        let hub = hub();
        hub.attached();
        let waiter = hub.register(SESSION.into());
        waiter.set_run(Some("run-reader"));
        let bus = bus();
        let mut cursor = cursor(&bus, &hub).await;
        let mut message = event(RunEventKind::Ended, "run-reader", 1, SESSION, EPOCH);
        if let Some(reader) = reader {
            message.subject = account()
                .event_subject_with_reader("broca", "run.ended", 1, reader)
                .unwrap();
            message.id = event_key(EPOCH, "run-reader", 1, &message.subject, None);
        }
        publish(&bus, &message).await;
        assert!(consume_one(&mut cursor, &hub, &account()).await.unwrap());
        assert_eq!(cursor.acks, 1, "{reader:?}");
        assert!(cursor.terms.is_empty(), "{reader:?}");
        assert_eq!(hub.health()["applied"], applied, "{reader:?}");
        assert_eq!(hub.health()["ignored"], ignored, "{reader:?}");
        assert_eq!(
            ready(&waiter).await,
            (applied == 1).then_some(WakeReason::Ended),
            "{reader:?}"
        );
    }
}

#[test]
fn broca_run_event_subject_parser_rejects_malformed_and_foreign_account_subjects() {
    let mut message = event(RunEventKind::Ended, "run-parser", 1, SESSION, EPOCH);
    for subject in [
        "ck.box_other.event.broca.run.ended.v1",
        "ck.box_test.event.broca.run.ended.v01",
        "ck.box_test.event.broca.run.ended.v1.prefrontal-core.extra",
        "ck.box_test.event.broca.run.*.v1",
        "ck.box_test.event.broca.run.ended",
    ] {
        message.subject = subject.into();
        assert_eq!(
            decode_notice(&message, &account()).unwrap_err(),
            format!("unexpected event subject {subject}")
        );
    }
}

#[tokio::test(start_paused = true)]
async fn waiter_times_out_contended_hub_and_drop_never_blocks() {
    let hub = hub();
    let waiter = hub.register("locked-session".into());
    let held = hub.state.lock().unwrap();
    let start = Instant::now();
    assert_eq!(
        waiter.wait(start + Duration::from_secs(60)).await,
        WakeReason::LockTimeout
    );
    assert_eq!(start.elapsed(), Duration::from_secs(1));
    drop(waiter);
    drop(held);
    assert_eq!(hub.health()["waiters"], 0);
}

#[tokio::test(start_paused = true)]
async fn waiter_times_out_contended_cell_without_parking_the_runtime() {
    let hub = hub();
    let waiter = hub.register("locked-cell".into());
    let _held = waiter.cell.state.lock().unwrap();
    assert_eq!(
        waiter.wait(Instant::now() + Duration::from_secs(60)).await,
        WakeReason::LockTimeout
    );
}

#[tokio::test(start_paused = true)]
async fn notification_storm_cannot_postpone_poll_or_deadline() {
    let hub = hub();
    let waiter = hub.register("noisy-session".into());
    let storm = tokio::spawn({
        let cell = waiter.cell.clone();
        async move {
            loop {
                cell.notify.notify_one();
                tokio::time::advance(Duration::from_millis(100)).await;
            }
        }
    });
    let start = Instant::now();
    assert_eq!(
        waiter.wait(start + Duration::from_secs(60)).await,
        WakeReason::Poll
    );
    assert!(start.elapsed() <= Duration::from_secs(3));
    let deadline = Instant::now() + Duration::from_secs(1);
    assert_eq!(waiter.wait(deadline).await, WakeReason::Deadline);
    storm.abort();
}

/// Resolve `wait` if it is already decided, without letting time pass.
async fn ready(waiter: &RunWaiter) -> Option<WakeReason> {
    tokio::time::timeout(
        Duration::from_millis(1),
        waiter.wait(Instant::now() + Duration::from_secs(3600)),
    )
    .await
    .ok()
}

#[test]
fn broca_run_event_goldens_keep_their_pinned_bytes() {
    let sums = SHA256SUMS
        .lines()
        .map(|line| {
            let (digest, file) = line.split_once("  ").unwrap();
            (file.to_owned(), digest.to_owned())
        })
        .collect::<HashMap<_, _>>();
    assert_eq!(sums.len(), GOLDENS.len());
    for (file, bytes) in GOLDENS {
        assert_eq!(
            format!("{:x}", Sha256::digest(bytes)),
            sums[file],
            "{file} drifted from SHA256SUMS"
        );
    }
    // The claim-check reply carries the body as JCS text; the bus never does.
    let reply: Value = serde_json::from_slice(golden("bus_event.get.reply.json")).unwrap();
    assert_eq!(reply["state"], "found");
    let body: Value = serde_json::from_str(reply["jcs"].as_str().unwrap()).unwrap();
    assert_eq!(body["session_ref"], SESSION);
}

const STORE_SAMPLES: [(&str, &[u8], RunEventKind, &str, &str, u64); 5] = [
    (
        "01-run.started.json",
        include_bytes!(
            "../../../../../test-vectors/broca-run-events-store-1116/01-run.started.json"
        ),
        RunEventKind::Started,
        "r1",
        "9ff791461dcb486a0d391edf3c54fbde",
        3,
    ),
    (
        "02-run.steer_consumed.json",
        include_bytes!(
            "../../../../../test-vectors/broca-run-events-store-1116/02-run.steer_consumed.json"
        ),
        RunEventKind::SteerConsumed,
        "r1",
        "9ff791461dcb486a0d391edf3c54fbde",
        12,
    ),
    (
        "03-run.ended.json",
        include_bytes!("../../../../../test-vectors/broca-run-events-store-1116/03-run.ended.json"),
        RunEventKind::Ended,
        "r1",
        "9ff791461dcb486a0d391edf3c54fbde",
        17,
    ),
    (
        "04-run.started.json",
        include_bytes!(
            "../../../../../test-vectors/broca-run-events-store-1116/04-run.started.json"
        ),
        RunEventKind::Started,
        "r2",
        "1624d0ef0d1e218eb93aed2001791fd7",
        3,
    ),
    (
        "05-run.paused.json",
        include_bytes!(
            "../../../../../test-vectors/broca-run-events-store-1116/05-run.paused.json"
        ),
        RunEventKind::Paused,
        "r2",
        "1624d0ef0d1e218eb93aed2001791fd7",
        7,
    ),
];

fn store_sample(index: usize) -> RunEventNotice {
    let (file, bytes, kind, run_id, epoch, seq) = STORE_SAMPLES[index];
    let sample: Value = serde_json::from_slice(bytes).unwrap();
    let subject = sample["subject"].as_str().unwrap().to_owned();
    let account_name = subject.split('.').nth(1).expect("subject account");
    let account = AccountNames::derive(account_name).unwrap();
    let message = Message {
        subject,
        id: sample["nats_msg_id"].as_str().unwrap().into(),
        digest: ContentDigest::of_bytes(sample["body"].as_str().unwrap().as_bytes()),
        headers: sample["headers"]
            .as_object()
            .unwrap()
            .iter()
            .map(|(key, value)| (key.clone(), value.as_str().unwrap().to_owned()))
            .collect(),
    };
    let decoded = decode_notice(&message, &account)
        .unwrap_or_else(|error| panic!("{file}: {error}"))
        .unwrap_or_else(|| panic!("{file}: ignored"));
    let BrocaEvent::Run(decoded) = decoded else {
        panic!("{file}: not a run event")
    };
    let expected_ref =
        cortexkit_role_llm_runner::session_ref(&cortexkit_role_llm_runner::SessionIdentity {
            runner: "broca",
            harness: "store-actor",
            session: "s1",
        });
    assert_eq!(expected_ref, "32db1a5342168526c10b5dedf01c1760");
    assert_eq!(decoded.kind, kind, "{file}");
    assert_eq!(decoded.run_id, run_id, "{file}");
    assert_eq!(decoded.session_ref, expected_ref, "{file}");
    assert_eq!(decoded.epoch, epoch, "{file}");
    assert_eq!(decoded.seq, seq, "{file}");
    decoded
}

#[test]
fn broca_run_events_store_01_started() {
    store_sample(0);
}
#[test]
fn broca_run_events_store_02_steer_consumed() {
    store_sample(1);
}
#[test]
fn broca_run_events_store_03_ended() {
    store_sample(2);
}
#[test]
fn broca_run_events_store_04_started() {
    store_sample(3);
}
#[test]
fn broca_run_events_store_05_paused() {
    store_sample(4);
}

#[tokio::test]
async fn broca_run_events_store_publications_wake_waiter_and_worker() {
    let hub = hub();
    hub.attached();
    let session = "32db1a5342168526c10b5dedf01c1760";
    let waiter = hub.register(session.into());
    hub.note_worker(session, "ses-1", "substrate:broca");
    hub.take_worker_wakes();
    assert!(hub.worker_status_due(session, true));
    waiter.set_run(Some("r1"));
    hub.note_worker_run(session, Some("r1"));
    assert!(hub.apply(&store_sample(0)));
    assert_eq!(ready(&waiter).await, None);
    assert!(hub.take_worker_wakes().0.is_empty());
    assert!(!hub.worker_status_due(session, true));
    assert!(hub.apply(&store_sample(1)));
    assert_eq!(ready(&waiter).await, None);
    assert_eq!(
        hub.take_worker_wakes().0,
        vec![("ses-1".into(), "substrate:broca".into())]
    );
    assert!(hub.worker_status_due(session, true));
    assert!(!hub.worker_status_due(session, true));
    assert!(hub.apply(&store_sample(2)));
    assert_eq!(ready(&waiter).await, Some(WakeReason::Ended));
    hub.take_worker_wakes();
    assert!(hub.worker_status_due(session, true));
    waiter.set_run(Some("r2"));
    hub.note_worker_run(session, Some("r2"));
    assert!(hub.apply(&store_sample(3)));
    assert_eq!(ready(&waiter).await, Some(WakeReason::Gap));
    hub.take_worker_wakes();
    assert!(hub.worker_status_due(session, true));
    assert!(hub.apply(&store_sample(4)));
    assert_eq!(ready(&waiter).await, Some(WakeReason::Paused));
}

#[tokio::test]
async fn broca_golden_events_decode_and_an_ended_event_wakes_its_waiter() {
    let hub = hub();
    hub.attached();
    let waiter = hub.register(SESSION.into());
    waiter.set_run(Some("run-golden"));
    let bus = bus();
    let mut cursor = cursor(&bus, &hub).await;
    for (file, body) in GOLDENS
        .iter()
        .filter(|(file, _)| *file != "bus_event.get.reply.json")
    {
        let kind = kind_of(file);
        let message = message_for(kind, body, EPOCH);
        let decoded = notice(&message);
        assert_eq!(decoded.kind, kind, "{file}");
        assert_eq!(decoded.run_id, "run-golden", "{file}");
        assert_eq!(decoded.seq, 42, "{file}");
        assert_eq!(decoded.session_ref, SESSION, "{file}");
        publish(&bus, &message).await;
    }
    // run.started proves the publisher serves this session and asks for no read.
    assert!(consume_one(&mut cursor, &hub, &account()).await.unwrap());
    assert_eq!(ready(&waiter).await, None);
    // run.paused then run.ended before the waiter reads: one read covers both.
    for _ in 0..2 {
        assert!(consume_one(&mut cursor, &hub, &account()).await.unwrap());
    }
    assert_eq!(ready(&waiter).await, Some(WakeReason::Paused));
    // ended.interrupted carries the same (epoch, run_id, seq) as ended.completed: a
    // duplicate of one lifecycle event, acknowledged without another wake. The
    // steer and progress events of a run whose start was seen ask for no read.
    for _ in 0..3 {
        assert!(consume_one(&mut cursor, &hub, &account()).await.unwrap());
    }
    assert!(!consume_one(&mut cursor, &hub, &account()).await.unwrap());
    assert_eq!(cursor.acks, 6);
    assert!(cursor.terms.is_empty());
    let health = hub.health();
    assert_eq!(health["duplicates"], 1, "{health}");
    assert_eq!(health["applied"], 5, "{health}");
    assert_eq!(ready(&waiter).await, None);
}

#[tokio::test]
async fn broca_run_events_with_malformed_headers_are_terminated_not_acked() {
    let hub = hub();
    hub.attached();
    let waiter = hub.register(SESSION.into());
    let good = event(RunEventKind::Ended, "run-1", 7, SESSION, EPOCH);
    let mut cases = Vec::new();
    let mut leading_zero = good.clone();
    leading_zero.headers.insert("seq".into(), "07".into());
    cases.push(("seq not canonical decimal", leading_zero));
    let mut forged_id = good.clone();
    forged_id.id = event_key(EPOCH, "run-1", 8, &good.subject, None);
    cases.push(("id of another event", forged_id));
    let mut short_ref = good.clone();
    short_ref
        .headers
        .insert("session_ref".into(), "0123".into());
    cases.push(("short session_ref", short_ref));
    let mut wrong_kind = good.clone();
    wrong_kind
        .headers
        .insert("kind".into(), "run.started".into());
    cases.push(("kind differs from subject", wrong_kind));
    let mut no_epoch = good.clone();
    no_epoch.headers.remove("epoch");
    cases.push(("epoch missing", no_epoch));
    let mut other_account = good.clone();
    other_account.subject = "ck.box_other.event.broca.run.ended.v1".into();
    cases.push(("another account", other_account));
    for (case, message) in &cases {
        assert!(decode_notice(message, &account()).is_err(), "{case}");
    }
    let bus = bus();
    let mut cursor = cursor(&bus, &hub).await;
    for (_, message) in &cases {
        publish(&bus, message).await;
    }
    for _ in &cases {
        assert!(consume_one(&mut cursor, &hub, &account()).await.unwrap());
    }
    assert!(!consume_one(&mut cursor, &hub, &account()).await.unwrap());
    assert_eq!(cursor.acks, 0);
    assert_eq!(cursor.terms.len(), cases.len());
    assert_eq!(hub.health()["refused"], cases.len() as u64);
    assert_eq!(ready(&waiter).await, None, "a refused event wakes nobody");
    // An event kind this core does not know is not malformed: acked and ignored.
    let mut newer = good.clone();
    newer.subject = "ck.box_test.event.broca.run.resumed.v1".into();
    assert_eq!(decode_notice(&newer, &account()), Ok(None));
}

#[tokio::test]
async fn broca_run_event_duplicates_and_out_of_order_redeliveries_are_idempotent() {
    let hub = hub();
    hub.attached();
    let waiter = hub.register(SESSION.into());
    waiter.set_run(Some("run-1"));
    let started = notice(&event(RunEventKind::Started, "run-1", 1, SESSION, EPOCH));
    let ended = notice(&event(RunEventKind::Ended, "run-1", 9, SESSION, EPOCH));
    assert!(hub.apply(&started));
    assert!(hub.apply(&ended));
    assert_eq!(ready(&waiter).await, Some(WakeReason::Ended));
    // At-least-once delivery repeats both, in any order: nothing changes.
    assert!(!hub.apply(&ended));
    assert!(!hub.apply(&started));
    assert_eq!(ready(&waiter).await, None);
    let health = hub.health();
    assert_eq!(health["duplicates"], 2, "{health}");
    assert_eq!(health["gaps"], 0, "{health}");
}

#[tokio::test]
async fn broca_run_event_gap_asks_for_exactly_one_reconcile_read() {
    let hub = hub();
    hub.attached();
    let waiter = hub.register(SESSION.into());
    waiter.set_run(Some("run-1"));
    // A run whose start this waiter never saw: an event was lost on the way.
    assert!(hub.apply(&notice(&event(
        RunEventKind::SteerConsumed,
        "run-1",
        4,
        SESSION,
        EPOCH
    ))));
    assert_eq!(ready(&waiter).await, Some(WakeReason::Gap));
    assert!(hub.apply(&notice(&event(
        RunEventKind::SteerConsumed,
        "run-1",
        6,
        SESSION,
        EPOCH
    ))));
    assert_eq!(ready(&waiter).await, None, "one reconcile per gap");
    // A new WAL lineage for the session is a gap as well.
    assert!(hub.apply(&notice(&event(
        RunEventKind::Started,
        "run-1",
        2,
        SESSION,
        "lineage-2"
    ))));
    assert_eq!(ready(&waiter).await, Some(WakeReason::Gap));
    assert!(hub.apply(&notice(&event(
        RunEventKind::Started,
        "run-2",
        3,
        SESSION,
        "lineage-2"
    ))));
    assert_eq!(ready(&waiter).await, None);
    assert_eq!(hub.health()["gaps"], 1);
}

#[tokio::test(start_paused = true)]
async fn broca_run_events_detached_poll_switches_to_a_status_backstop_after_session_events() {
    let hub = hub();
    hub.detached("no credential yet");
    let waiter = hub.register(SESSION.into());
    assert!(waiter.check_immediately());
    let deadline = Instant::now() + Duration::from_secs(3600);
    let start = Instant::now();
    assert_eq!(waiter.wait(deadline).await, WakeReason::Poll);
    assert_eq!(start.elapsed(), DETACHED_POLL);
    // Attaching asks for one reconcile read at once.
    let attach = {
        let hub = Arc::clone(&hub);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(10)).await;
            hub.attached();
        })
    };
    let start = Instant::now();
    assert_eq!(waiter.wait(deadline).await, WakeReason::Reconcile);
    assert_eq!(start.elapsed(), Duration::from_secs(10));
    attach.await.unwrap();
    assert!(!waiter.check_immediately());
    // Starting a run switches to bounded status probes. A missing end event
    // must not hide the answer for the rest of the call's deadline.
    hub.apply(&notice(&event(
        RunEventKind::Started,
        "run-1",
        1,
        SESSION,
        EPOCH,
    )));
    let end = {
        let hub = Arc::clone(&hub);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(600)).await;
            hub.apply(&notice(&event(
                RunEventKind::Ended,
                "run-1",
                5,
                SESSION,
                EPOCH,
            )));
        })
    };
    let start = Instant::now();
    let mut probes = 0;
    loop {
        match waiter.wait(deadline).await {
            WakeReason::Poll => probes += 1,
            WakeReason::Ended => break,
            other => panic!("unexpected wake {other:?}"),
        }
    }
    assert!((19..=20).contains(&probes), "bounded probes: {probes}");
    assert_eq!(start.elapsed(), Duration::from_secs(600));
    end.await.unwrap();
    assert_eq!(hub.health()["reconciles"], 1);
}

#[tokio::test(start_paused = true)]
async fn broca_run_events_silent_while_attached_poll_at_the_old_cadence_after_a_grace() {
    let hub = hub();
    hub.attached();
    let waiter = hub.register(SESSION.into());
    let deadline = Instant::now() + Duration::from_secs(3600);
    let start = Instant::now();
    assert_eq!(waiter.wait(deadline).await, WakeReason::Poll);
    assert_eq!(start.elapsed(), SILENT_GRACE);
    let start = Instant::now();
    assert_eq!(waiter.wait(deadline).await, WakeReason::Poll);
    assert_eq!(start.elapsed(), SILENT_POLL);
    assert_eq!(hub.health()["silent_fallback_calls"], 1);
    // The first session event replaces the fast fallback with the slow backstop.
    hub.apply(&notice(&event(
        RunEventKind::Progress,
        "run-1",
        3,
        SESSION,
        EPOCH,
    )));
    assert_eq!(ready(&waiter).await, Some(WakeReason::Gap));
    let short = Instant::now() + Duration::from_secs(120);
    let start = Instant::now();
    assert_eq!(waiter.wait(short).await, WakeReason::Poll);
    assert_eq!(start.elapsed(), EVENT_STATUS_BACKSTOP);
    // Without a consumer at all, waiters keep the pre-event cadence.
    let unconfigured = Arc::new(BrocaRunEvents::default());
    let legacy = unconfigured.register(SESSION.into());
    assert!(legacy.check_immediately());
    let start = Instant::now();
    assert_eq!(legacy.wait(deadline).await, WakeReason::Poll);
    assert_eq!(start.elapsed(), LEGACY_POLL);
}

#[tokio::test(start_paused = true)]
async fn broca_run_events_progress_does_not_postpone_the_status_backstop() {
    let hub = hub();
    hub.attached();
    let waiter = hub.register(SESSION.into());
    hub.apply(&notice(&event(
        RunEventKind::Started,
        "run-1",
        1,
        SESSION,
        EPOCH,
    )));
    let progress = {
        let hub = Arc::clone(&hub);
        tokio::spawn(async move {
            for seq in 2..=8 {
                tokio::time::sleep(Duration::from_secs(10)).await;
                hub.apply(&notice(&event(
                    RunEventKind::Progress,
                    "run-1",
                    seq,
                    SESSION,
                    EPOCH,
                )));
            }
        })
    };
    let start = Instant::now();
    assert_eq!(
        waiter.wait(start + Duration::from_secs(120)).await,
        WakeReason::Poll
    );
    assert_eq!(start.elapsed(), EVENT_STATUS_BACKSTOP);
    progress.abort();
}

/// Another session's recent event shows the publisher is live, so a waiter whose
/// own events are late waits for them: no two-second polling, only a slow
/// backstop. A timely end event still wakes it before that backstop.
#[tokio::test(start_paused = true)]
async fn broca_run_events_late_for_one_session_while_live_wait_with_a_slow_backstop() {
    const OTHER: &str = "fedcba9876543210fedcba9876543210";
    let hub = hub();
    hub.attached();
    assert!(!hub.publisher_live(), "no event yet");
    hub.apply(&notice(&event(
        RunEventKind::Progress,
        "run-other",
        1,
        OTHER,
        EPOCH,
    )));
    assert!(hub.publisher_live());
    let waiter = hub.register(SESSION.into());
    let deadline = Instant::now() + Duration::from_secs(3600);
    let start = Instant::now();
    assert_eq!(waiter.wait(deadline).await, WakeReason::Poll);
    assert_eq!(
        start.elapsed(),
        LIVE_SILENT_POLL,
        "the first poll waits out the backstop"
    );
    let health = hub.health();
    assert_eq!(health["silent_fallback_calls"], 0, "{health}");
    assert_eq!(health["attached_polls"], 1, "{health}");
    // Its run starts late and ends: one wake, for the end.
    hub.apply(&notice(&event(
        RunEventKind::Started,
        "run-1",
        1,
        SESSION,
        EPOCH,
    )));
    assert_eq!(ready(&waiter).await, None);
    hub.apply(&notice(&event(
        RunEventKind::Ended,
        "run-1",
        2,
        SESSION,
        EPOCH,
    )));
    assert_eq!(ready(&waiter).await, Some(WakeReason::Ended));
    assert_eq!(hub.health()["attached_polls"], 1);
    // Past the live window with no event, a new waiter falls back to the old cadence.
    tokio::time::advance(PUBLISHER_LIVE_WINDOW).await;
    assert!(!hub.publisher_live());
    let silent = hub.register(OTHER.into());
    let start = Instant::now();
    assert_eq!(silent.wait(deadline).await, WakeReason::Poll);
    assert_eq!(start.elapsed(), SILENT_GRACE);
}

/// Events reaching no waiting call and no worker are counted (and the first one
/// logged), so a session-key mismatch shows in health instead of only as polling.
#[tokio::test]
async fn broca_run_events_for_no_registered_session_count_as_unmatched() {
    let hub = hub();
    hub.attached();
    let waiter = hub.register(SESSION.into());
    hub.apply(&notice(&event(
        RunEventKind::Started,
        "run-1",
        1,
        SESSION,
        EPOCH,
    )));
    hub.apply(&notice(&event(
        RunEventKind::Started,
        "run-9",
        1,
        "fedcba9876543210fedcba9876543210",
        EPOCH,
    )));
    hub.apply(&notice(&event(
        RunEventKind::Started,
        "run-1",
        1,
        SESSION,
        EPOCH,
    )));
    let health = hub.health();
    assert_eq!(health["received"], 3, "{health}");
    assert_eq!(health["applied"], 2, "{health}");
    assert_eq!(health["unmatched"], 1, "{health}");
    assert_eq!(hub.session_event_count(SESSION), Some(1));
    let mut last = None;
    assert!(hub.counter_line(&mut last).unwrap().contains("unmatched=1"));
    assert!(
        hub.counter_line(&mut last).is_none(),
        "unchanged counters log nothing"
    );
    drop(waiter);
}

#[test]
fn broca_run_events_sample_mismatched_waiter_keys_once_and_bounded() {
    const OTHER: &str = "ffffffffffffffffffffffffffffffff";
    const MATCHED: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let hub = hub();
    let unrelated = notice(&event(RunEventKind::Started, "other-run", 1, OTHER, EPOCH));
    hub.apply(&unrelated);
    assert!(!hub.lock().waiter_mismatch_logged);
    let dropped = hub.register("stale".into());
    drop(dropped);
    hub.apply(&notice(&event(
        RunEventKind::Ended,
        "other-run",
        2,
        OTHER,
        EPOCH,
    )));
    assert!(!hub.lock().waiter_mismatch_logged);

    let waiters = ["d", "b", "a", "c"].map(|key| hub.register(key.repeat(32)));
    hub.apply(&notice(&event(
        RunEventKind::Started,
        "matched-run",
        1,
        MATCHED,
        EPOCH,
    )));
    assert!(!hub.lock().waiter_mismatch_logged);
    let sample = BrocaRunEvents::note_waiter_mismatch(&mut hub.lock(), true);
    assert_eq!(
        sample,
        Some(["a", "b", "c"].map(|key| key.repeat(32)).to_vec())
    );
    assert_eq!(
        BrocaRunEvents::note_waiter_mismatch(&mut hub.lock(), true),
        None
    );

    // Worker-only traffic can reveal a mismatch too; it must not suppress the
    // waiter-key diagnostic just because the worker's key matched.
    let worker_hub = self::hub();
    let waiter = worker_hub.register(SESSION.into());
    worker_hub.note_worker(OTHER, "worker", "prefrontal-core-broca");
    worker_hub.apply(&unrelated);
    assert!(worker_hub.lock().waiter_mismatch_logged);
    assert_eq!(worker_hub.health()["unmatched"], 0);

    let skipped_hub = self::hub();
    let skipped_waiter = skipped_hub.register(SESSION.into());
    skipped_hub.apply_skipped(&SkippedNotice {
        session_ref: OTHER.into(),
        epoch: EPOCH.into(),
        seq: 1,
        event_key: "marker".into(),
    });
    assert!(skipped_hub.lock().waiter_mismatch_logged);
    drop((waiters, waiter, skipped_waiter));
}

#[test]
fn broca_worker_status_reads_follow_events_while_attached() {
    let hub = BrocaRunEvents::default();
    hub.note_worker(SESSION, "ses-1", "prefrontal-core-broca");
    assert!(
        hub.worker_status_due(SESSION, true),
        "no consumer: every sweep"
    );
    assert!(hub.worker_status_due(SESSION, true));
    hub.attached();
    let (polls, _) = hub.take_worker_wakes();
    assert_eq!(
        polls,
        vec![("ses-1".into(), "prefrontal-core-broca".into())]
    );
    assert!(hub.worker_status_due(SESSION, true), "the attach reconcile");
    assert!(
        !hub.worker_status_due(SESSION, true),
        "wait for events after reconciliation"
    );
    // Core's own state names the run, so its start needs no status read.
    hub.note_worker_run(SESSION, Some("run-1"));
    hub.apply(&notice(&event(
        RunEventKind::Started,
        "run-1",
        1,
        SESSION,
        EPOCH,
    )));
    hub.take_worker_wakes();
    assert!(!hub.worker_status_due(SESSION, true), "events serve it now");
    assert!(
        hub.worker_status_due(SESSION, false),
        "held work still reads"
    );
    hub.apply(&notice(&event(
        RunEventKind::Progress,
        "run-1",
        2,
        SESSION,
        EPOCH,
    )));
    assert_eq!(
        hub.take_worker_wakes(),
        (vec![], vec![("ses-1".into(), "run-1".into())])
    );
    assert!(
        !hub.worker_status_due(SESSION, true),
        "progress reads no status"
    );
    hub.apply(&notice(&event(
        RunEventKind::Ended,
        "run-1",
        3,
        SESSION,
        EPOCH,
    )));
    assert_eq!(hub.take_worker_wakes().0.len(), 1);
    assert!(hub.worker_status_due(SESSION, true));
    assert!(!hub.worker_status_due(SESSION, true), "one read per event");
    hub.detached("bus disconnected");
    assert!(!hub.worker_status_due(SESSION, true), "read a moment ago");
}

/// A run core's state does not name (a send answered `pending` that became a run, or a
/// run someone else started) is learned by one status read when it starts. The start of
/// the run core already knows stays a progress note.
#[test]
fn broca_worker_start_of_a_run_core_does_not_know_reads_status_once() {
    let hub = BrocaRunEvents::default();
    hub.note_worker(SESSION, "ses-1", "substrate:broca");
    hub.note_worker_run(SESSION, Some("run-old"));
    hub.attached();
    hub.take_worker_wakes();
    assert!(hub.worker_status_due(SESSION, true), "the attach reconcile");
    assert!(!hub.worker_status_due(SESSION, true));
    hub.apply(&notice(&event(
        RunEventKind::Started,
        "run-old",
        1,
        SESSION,
        EPOCH,
    )));
    assert_eq!(
        hub.take_worker_wakes(),
        (vec![], vec![("ses-1".into(), "run-old".into())]),
        "the known run's start is a progress note"
    );
    assert!(
        !hub.worker_status_due(SESSION, true),
        "the known run's start reads no status"
    );
    hub.apply(&notice(&event(
        RunEventKind::Started,
        "run-new",
        2,
        SESSION,
        EPOCH,
    )));
    assert_eq!(
        hub.take_worker_wakes(),
        (vec![("ses-1".into(), "substrate:broca".into())], vec![]),
        "an unknown run's start queues the worker once"
    );
    assert!(hub.worker_status_due(SESSION, true));
    assert!(!hub.worker_status_due(SESSION, true), "one read per start");
}

#[tokio::test(start_paused = true)]
async fn broca_worker_silent_events_probe_at_the_stall_bound_and_retry_when_detached() {
    let hub = hub();
    hub.attached();
    hub.note_worker(SESSION, "ses-1", "substrate:broca");
    hub.note_worker_run(SESSION, Some("run-1"));
    assert!(hub.worker_status_due(SESSION, true));
    hub.apply(&notice(&event(
        RunEventKind::Started,
        "run-1",
        1,
        SESSION,
        EPOCH,
    )));
    for tick in 1..10 {
        tokio::time::advance(Duration::from_secs(30)).await;
        hub.note_worker(SESSION, "ses-1", "substrate:broca");
        assert!(hub.worker_event_served(SESSION));
        assert!(!hub.worker_status_due(SESSION, true), "tick {tick}");
    }
    tokio::time::advance(Duration::from_secs(30)).await;
    assert!(!hub.worker_event_served(SESSION));
    assert!(
        hub.worker_status_due(SESSION, true),
        "five minutes of silence"
    );
    assert!(
        !hub.worker_status_due(SESSION, true),
        "one probe, not every sweep"
    );
    tokio::time::advance(WORKER_EVENT_SILENCE).await;
    assert!(
        hub.worker_status_due(SESSION, true),
        "sustained silence remains observable"
    );
    hub.detached("lost bus");
    tokio::time::advance(DETACHED_POLL).await;
    assert!(hub.worker_status_due(SESSION, true));
    assert!(
        hub.worker_status_due(SESSION, false),
        "read failures and held work still retry"
    );
}

#[tokio::test(start_paused = true)]
async fn broca_worker_missing_start_and_lineage_change_reconcile_once() {
    let hub = hub();
    hub.attached();
    hub.note_worker(SESSION, "ses-1", "substrate:broca");
    assert!(hub.worker_status_due(SESSION, true));
    for (seq, epoch) in [(1, EPOCH), (2, EPOCH), (3, "new-lineage")] {
        hub.apply(&notice(&event(
            RunEventKind::Progress,
            "run-1",
            seq,
            SESSION,
            epoch,
        )));
        assert_eq!(hub.worker_status_due(SESSION, true), seq != 2);
        assert!(!hub.worker_status_due(SESSION, true));
        assert_eq!(
            hub.worker_event_served(SESSION),
            seq == 2,
            "a gap is not flow"
        );
    }
}

#[test]
fn broca_session_ref_matches_the_commons_derivation_of_cores_bind() {
    let root = Path::new("/work/repo");
    let bind = crate::llm_runner_consumer::bind_identity(root, "ses_1");
    assert_eq!(bind.session, "alfonso:ses_1");
    let expected =
        cortexkit_role_llm_runner::session_ref(&cortexkit_role_llm_runner::SessionIdentity {
            runner: "broca",
            harness: "broca",
            session: "alfonso:ses_1",
        });
    assert_eq!(session_ref_for(root, "ses_1"), expected);
    // The folder is not an input: another spelling of the same project names
    // the same session.
    assert_eq!(
        session_ref_for(Path::new("/private/work/repo"), "ses_1"),
        expected
    );
    assert!(lower_hex(&expected, 32));
}

/// The synthetic `run.skipped` marker (see tests/fixtures/broca/README.md).
const SKIPPED_SAMPLE: &[u8] =
    include_bytes!("../../../tests/fixtures/broca/bus_event.run_skipped.example.json");
const BROCA_FIXTURE_SUMS: &str = include_str!("../../../tests/fixtures/broca/SHA256SUMS");
/// The session the synthetic marker names.
const SKIPPED_SESSION: &str = "000000abc123def456abc123def456ab";

fn skipped_account() -> AccountNames {
    AccountNames::derive("acct_example_0001").unwrap()
}

/// The marker as the bus delivers it, and its body as `run.event.get`
/// would serve it.
fn skipped_sample() -> (Message, Value) {
    let sample: Value = serde_json::from_slice(SKIPPED_SAMPLE).unwrap();
    let body = sample["body_jcs"].as_str().unwrap();
    let headers = sample["headers"]
        .as_object()
        .unwrap()
        .iter()
        .map(|(name, value)| (name.clone(), value.as_str().unwrap().to_owned()))
        .collect::<Headers>();
    let message = Message {
        subject: sample["subject"].as_str().unwrap().to_owned(),
        id: sample["id"].as_str().unwrap().to_owned(),
        digest: ContentDigest::of_bytes(body.as_bytes()),
        headers,
    };
    (message, serde_json::from_str(body).unwrap())
}

#[test]
fn broca_run_skipped_sample_keeps_its_pinned_bytes_and_decodes() {
    let pinned = BROCA_FIXTURE_SUMS
        .lines()
        .find_map(|line| line.strip_suffix("  bus_event.run_skipped.example.json"))
        .expect("SHA256SUMS pins the run.skipped sample");
    assert_eq!(format!("{:x}", Sha256::digest(SKIPPED_SAMPLE)), pinned);
    let (message, _) = skipped_sample();
    let sample: Value = serde_json::from_slice(SKIPPED_SAMPLE).unwrap();
    assert_eq!(
        format!(
            "{:x}",
            Sha256::digest(sample["body_jcs"].as_str().unwrap().as_bytes())
        ),
        "ba595ee96f193f8c770c6f191e21bb8f9b029d040041d5e3a8d5af4f0af72c4e",
        "the canonical marker body"
    );
    assert_eq!(
        decode_notice(&message, &skipped_account()),
        Ok(Some(BrocaEvent::Skipped(SkippedNotice {
            session_ref: SKIPPED_SESSION.into(),
            epoch: "epoch-a".into(),
            seq: 2,
            event_key: "61119abcf22f93967f963beeb6da7080165a8148f01a47853cf9300e98385d52".into(),
        })))
    );
}

/// Production checks only the id's shape, because `from_seq` is only in the body.
/// Recomputing the marker id from the body pins Broca's formula:
/// SHA-256 of the JCS array `[epoch, session_ref, from_seq, to_seq, subject]`.
#[test]
fn broca_run_skipped_sample_pins_brocas_id_formula() {
    let (message, body) = skipped_sample();
    assert_eq!(body["session_ref"], message.headers["session_ref"]);
    assert_eq!(body["to_seq"].to_string(), message.headers["seq"]);
    let string = |value: &str| serde_json::to_string(value).unwrap();
    let jcs = format!(
        "[{},{},{},{},{}]",
        string(&message.headers["epoch"]),
        string(body["session_ref"].as_str().unwrap()),
        body["from_seq"].as_u64().unwrap(),
        body["to_seq"].as_u64().unwrap(),
        string(&message.subject)
    );
    assert_eq!(format!("{:x}", Sha256::digest(jcs.as_bytes())), message.id);
}

#[tokio::test]
async fn broca_run_skipped_markers_with_a_run_id_bad_session_ref_or_non_hex_id_are_refused() {
    let hub = hub();
    hub.attached();
    let waiter = hub.register(SKIPPED_SESSION.into());
    let (good, _) = skipped_sample();
    let mut cases = Vec::new();
    let mut with_run = good.clone();
    with_run.headers.insert("run_id".into(), "run-1".into());
    cases.push(("carries a run_id", with_run));
    let mut empty_run = good.clone();
    empty_run.headers.insert("run_id".into(), String::new());
    cases.push(("carries an empty run_id", empty_run));
    let mut upper_ref = good.clone();
    upper_ref
        .headers
        .insert("session_ref".into(), SKIPPED_SESSION.to_uppercase());
    cases.push(("uppercase session_ref", upper_ref));
    let mut short_ref = good.clone();
    short_ref
        .headers
        .insert("session_ref".into(), "0000".into());
    cases.push(("short session_ref", short_ref));
    let mut non_hex_id = good.clone();
    non_hex_id.id = format!("{}g", &good.id[..63]);
    cases.push(("non-hex id", non_hex_id));
    let mut upper_id = good.clone();
    upper_id.id = good.id.to_uppercase();
    cases.push(("uppercase id", upper_id));
    let mut short_id = good.clone();
    short_id.id = good.id[..32].to_owned();
    cases.push(("short id", short_id));
    let mut zero_seq = good.clone();
    zero_seq.headers.insert("seq".into(), "0".into());
    cases.push(("seq zero", zero_seq));
    let mut wrong_kind = good.clone();
    wrong_kind.headers.insert("kind".into(), "run.ended".into());
    cases.push(("kind differs from subject", wrong_kind));
    for (case, message) in &cases {
        assert!(
            decode_notice(message, &skipped_account()).is_err(),
            "{case}"
        );
    }
    let bus = bus();
    let mut cursor = cursor(&bus, &hub).await;
    for (_, message) in &cases {
        publish(&bus, message).await;
    }
    for _ in &cases {
        assert!(consume_one(&mut cursor, &hub, &skipped_account())
            .await
            .unwrap());
    }
    assert_eq!(cursor.acks, 0);
    assert_eq!(cursor.terms.len(), cases.len());
    let health = hub.health();
    assert_eq!(health["refused"], cases.len() as u64, "{health}");
    assert_eq!(health["skipped_markers"], 0, "{health}");
    assert_eq!(ready(&waiter).await, None, "a refused marker wakes nobody");
}

#[tokio::test]
async fn broca_run_skipped_marker_wakes_waiters_on_its_session_and_not_others() {
    const OTHER: &str = "fedcba9876543210fedcba9876543210";
    let hub = hub();
    hub.attached();
    let mine = hub.register(SKIPPED_SESSION.into());
    mine.set_run(Some("run-1"));
    let other = hub.register(OTHER.into());
    let (marker, _) = skipped_sample();
    let bus = bus();
    let mut cursor = cursor(&bus, &hub).await;
    // Broca can republish an identical marker after a crash; the bus may redeliver.
    publish(&bus, &marker).await;
    publish(&bus, &marker).await;
    assert!(consume_one(&mut cursor, &hub, &skipped_account())
        .await
        .unwrap());
    assert_eq!(ready(&mine).await, Some(WakeReason::Gap));
    assert_eq!(ready(&other).await, None, "another session's waiter sleeps");
    assert!(consume_one(&mut cursor, &hub, &skipped_account())
        .await
        .unwrap());
    assert_eq!(
        ready(&mine).await,
        None,
        "a redelivered marker wakes nobody"
    );
    assert!(!consume_one(&mut cursor, &hub, &skipped_account())
        .await
        .unwrap());
    assert_eq!(cursor.acks, 2);
    assert!(cursor.terms.is_empty());
    let health = hub.health();
    assert_eq!(health["skipped_markers"], 1, "{health}");
    assert_eq!(health["duplicates"], 1, "{health}");
    assert_eq!(health["received"], 2, "{health}");
    let mut last = None;
    assert!(hub
        .counter_line(&mut last)
        .unwrap()
        .contains("skipped_markers=1"));
}

#[test]
fn broca_run_skipped_marker_makes_its_worker_status_due_exactly_once() {
    let hub = BrocaRunEvents::default();
    hub.note_worker(SKIPPED_SESSION, "ses-1", "prefrontal-core-broca");
    hub.attached();
    let _ = hub.take_worker_wakes();
    assert!(
        hub.worker_status_due(SKIPPED_SESSION, true),
        "the attach reconcile"
    );
    // A start of the run core knows shows the events serve this session, so the sweep
    // stops reading it.
    hub.note_worker_run(SKIPPED_SESSION, Some("run-1"));
    hub.apply(&notice(&event(
        RunEventKind::Started,
        "run-1",
        1,
        SKIPPED_SESSION,
        "epoch-a",
    )));
    hub.take_worker_wakes();
    assert!(!hub.worker_status_due(SKIPPED_SESSION, true));
    assert!(hub.worker_event_served(SKIPPED_SESSION));
    let before_marker = hub.session_change_count(SKIPPED_SESSION);
    let (marker, _) = skipped_sample();
    let BrocaEvent::Skipped(skipped) = decode_notice(&marker, &skipped_account()).unwrap().unwrap()
    else {
        panic!("the sample is a run.skipped marker");
    };
    assert!(hub.apply_skipped(&skipped));
    assert_eq!(
        hub.take_worker_wakes(),
        (
            vec![("ses-1".into(), "prefrontal-core-broca".into())],
            vec![]
        )
    );
    assert!(!hub.worker_event_served(SKIPPED_SESSION), "a read is owed");
    assert_eq!(hub.session_change_count(SKIPPED_SESSION), before_marker + 1);
    assert!(
        hub.worker_status_due(SKIPPED_SESSION, true),
        "the marker's read"
    );
    assert!(
        !hub.worker_status_due(SKIPPED_SESSION, true),
        "one read per marker"
    );
    assert!(
        !hub.worker_event_served(SKIPPED_SESSION),
        "reconciling a gap does not prove flow"
    );
    assert!(!hub.apply_skipped(&skipped), "the redelivered marker");
    assert_eq!(hub.take_worker_wakes(), (vec![], vec![]));
    assert!(
        !hub.worker_status_due(SKIPPED_SESSION, true),
        "a redelivery asks for no read"
    );
    assert!(
        !hub.worker_event_served(SKIPPED_SESSION),
        "a duplicate gap does not prove flow"
    );
    // The marker is not a run observation. A new worker gets one reconcile, then
    // waits for a real run event or the bounded silence probe, not another sweep.
    const FRESH: &str = "00112233445566778899aabbccddeeff";
    hub.note_worker(FRESH, "ses-2", "prefrontal-core-broca");
    let mut fresh = skipped.clone();
    fresh.session_ref = FRESH.into();
    assert!(hub.apply_skipped(&fresh));
    assert!(hub.worker_status_due(FRESH, true));
    assert!(!hub.worker_status_due(FRESH, true));
    assert!(!hub.worker_event_served(FRESH));
    let changes = hub.session_change_count(FRESH);
    hub.note_worker_run(FRESH, Some("run-fresh"));
    hub.apply(&notice(&event(
        RunEventKind::Started,
        "run-fresh",
        100,
        FRESH,
        &fresh.epoch,
    )));
    assert!(
        hub.worker_event_served(FRESH),
        "an intact start restores flow"
    );
    assert!(!hub.worker_status_due(FRESH, true));
    assert_eq!(hub.session_change_count(FRESH), changes + 1);
}

#[tokio::test]
async fn broca_unknown_future_kinds_are_still_acknowledged_and_ignored() {
    let hub = hub();
    hub.attached();
    let waiter = hub.register(SKIPPED_SESSION.into());
    let (marker, _) = skipped_sample();
    let mut newer = marker.clone();
    newer.subject = "ck.acct_example_0001.event.broca.run.rewound.v1".into();
    newer.headers.insert("kind".into(), "run.rewound".into());
    assert_eq!(decode_notice(&newer, &skipped_account()), Ok(None));
    let bus = bus();
    let mut cursor = cursor(&bus, &hub).await;
    publish(&bus, &newer).await;
    assert!(consume_one(&mut cursor, &hub, &skipped_account())
        .await
        .unwrap());
    assert_eq!(cursor.acks, 1);
    assert!(cursor.terms.is_empty());
    let health = hub.health();
    assert_eq!(health["ignored"], 1, "{health}");
    assert_eq!(health["skipped_markers"], 0, "{health}");
    assert_eq!(ready(&waiter).await, None, "an unknown kind wakes nobody");
}

// ---------------------------------------------------------------------------
// The runner-based session reference, and the folder-based one it replaces.
// ---------------------------------------------------------------------------

/// A hub with one waiter on `session`, registered the way every caller
/// registers one: under the reference [`session_ref_for`] computes.
fn hub_with_waiter(session: &str) -> (Arc<BrocaRunEvents>, RunWaiter, String) {
    let hub = hub();
    hub.attached();
    let reference = session_ref_for(Path::new("/work/repo"), session);
    let waiter = hub.register(reference.clone());
    waiter.set_run(Some("run-1"));
    (hub, waiter, reference)
}

#[tokio::test]
async fn run_events_match_their_session_under_the_runner_reference_and_the_folder_reference() {
    let current = session_ref_for(Path::new("/work/repo"), "ses_turn");
    let folder = legacy_session_ref_for(Path::new("/work/repo"), "ses_turn");
    assert_ne!(current, folder);
    // Broca switches its headers after core deploys, and events already queued
    // in its outbox keep the folder-based reference, so both must land.
    for (carried, label) in [(&folder, "folder-based"), (&current, "runner-based")] {
        let (hub, waiter, _) = hub_with_waiter("ses_turn");
        let other = hub.register(session_ref_for(Path::new("/work/repo"), "ses_other"));
        other.set_run(Some("run-1"));
        let bus = bus();
        let mut cursor = cursor(&bus, &hub).await;
        publish(
            &bus,
            &event(RunEventKind::Ended, "run-1", 2, carried, EPOCH),
        )
        .await;
        assert!(consume_one(&mut cursor, &hub, &account()).await.unwrap());
        assert!(cursor.terms.is_empty(), "{label}: {:?}", cursor.terms);
        assert_eq!(
            ready(&waiter).await,
            Some(WakeReason::Ended),
            "an event carrying the {label} reference wakes its session"
        );
        assert_eq!(ready(&other).await, None, "{label}: another session sleeps");
        assert_eq!(
            hub.session_event_count(&current),
            Some(1),
            "{label}: the event is recorded under the runner-based reference"
        );
        assert_eq!(hub.session_event_count(&folder), None, "{label}");
        let health = hub.health();
        assert_eq!(health["applied"], 1, "{label}: {health}");
        assert_eq!(health["refused"], 0, "{label}: {health}");
    }
}

#[tokio::test]
async fn a_skipped_marker_under_the_folder_reference_wakes_its_session() {
    let (hub, waiter, current) = hub_with_waiter("ses_gap");
    let (mut marker, _) = skipped_sample();
    // Only the marker id's shape is checked, so the header alone is rewritten.
    marker.headers.insert(
        "session_ref".into(),
        legacy_session_ref_for(Path::new("/work/repo"), "ses_gap"),
    );
    let BrocaEvent::Skipped(skipped) = decode_notice(&marker, &skipped_account()).unwrap().unwrap()
    else {
        panic!("a run.skipped marker decodes as one");
    };
    assert_eq!(skipped.session_ref, current);
    let bus = bus();
    let mut cursor = cursor(&bus, &hub).await;
    publish(&bus, &marker).await;
    assert!(consume_one(&mut cursor, &hub, &skipped_account())
        .await
        .unwrap());
    assert!(cursor.terms.is_empty(), "{:?}", cursor.terms);
    assert_eq!(ready(&waiter).await, Some(WakeReason::Gap));
    assert_eq!(hub.health()["skipped_markers"], 1);
}

#[test]
fn a_reference_core_never_computed_is_kept_as_it_came() {
    // Another core's session, or one this process has not looked at yet: the
    // reference is not translated, and nothing of this core's wakes for it.
    const STRANGER: &str = "0123456789abcdef0123456789abcdef";
    let message = event(RunEventKind::Ended, "run-1", 2, STRANGER, EPOCH);
    let BrocaEvent::Run(notice) = decode_notice(&message, &account()).unwrap().unwrap() else {
        panic!("an ended event decodes as a run event");
    };
    assert_eq!(notice.session_ref, STRANGER);
}

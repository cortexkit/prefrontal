use super::*;
use crate::bus::{
    broca_run_events::{event_key, BrocaRunEvents},
    event_cursor::core_event_filter,
    event_readers::EventCursor,
};
use async_trait::async_trait;
use cortexkit_bus_trait::{BusResult, ContentDigest, Headers, StreamCursor, StreamDelivery};
use serde_json::Value;
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
    time::Duration,
};

const STARTED: &str =
    include_str!("../../../../../test-vectors/thalamus-turn-events-v1/turn-started.json");
const ENDED: &str =
    include_str!("../../../../../test-vectors/thalamus-turn-events-v1/turn-ended.json");
const CAPTURED: &str = include_str!(
    "../../../../../test-vectors/not-delivered-step2-v1/blocked--turn-ended-notice.json"
);
const PUBLISHED_AT: i64 = 1_800_000_000_000;

fn account() -> AccountNames {
    AccountNames::derive("box_test").unwrap()
}

/// The notice Third-Party Harnesses publishes for one of its sample events.
fn turn(sample: &str) -> Message {
    let event = &serde_json::from_str::<Value>(sample).unwrap()["result"];
    let body: Value = serde_json::from_str(event["body"].as_str().unwrap()).unwrap();
    let name = event["event_name"].as_str().unwrap();
    Message {
        subject: account().event_subject(HARNESS_MODULE, name, 1).unwrap(),
        id: event["event_key"].as_str().unwrap().into(),
        digest: ContentDigest::of_bytes(event["body"].as_str().unwrap().as_bytes()),
        headers: Headers::from([(
            "session_ref".into(),
            body["session_ref"].as_str().unwrap().into(),
        )]),
    }
}

fn broca(kind: &str, seq: u64) -> Message {
    let subject = account().event_subject("broca", kind, 1).unwrap();
    let skipped = kind == "run.skipped";
    let mut headers = Headers::from([
        ("kind".into(), kind.into()),
        ("epoch".into(), "epoch".into()),
        ("seq".into(), seq.to_string()),
        ("session_ref".into(), "ab".repeat(16)),
    ]);
    if !skipped {
        headers.insert("run_id".into(), "run".into());
    }
    Message {
        id: if skipped {
            "cd".repeat(32)
        } else {
            event_key("epoch", "run", seq, &subject, None)
        },
        subject,
        digest: ContentDigest::of_bytes(b""),
        headers,
    }
}

#[test]
fn a_turn_event_names_the_session_prefrontal_opened() {
    // The session Thalamus recorded its samples with.
    let session_ref = crate::session_ref::hosted(HARNESS_MODULE, "pi", "turn-event-demo");
    for (sample, change, seq) in [
        (STARTED, RunChange::Started, 1),
        (ENDED, RunChange::Ended, 2),
    ] {
        assert_eq!(
            decode_turn(&turn(sample), &account()),
            Some(Ok(RunActivity {
                session_ref: session_ref.clone(),
                change,
                epoch: String::new(),
                seq,
                run_id: None,
            }))
        );
    }
}

#[test]
fn a_notice_captured_on_the_bus_decodes() {
    let wire: Value = serde_json::from_str(CAPTURED).unwrap();
    let header = |name: &str| wire["headers"][name][0].as_str().unwrap().to_owned();
    let message = Message {
        subject: wire["subject"].as_str().unwrap().into(),
        id: header("Nats-Msg-Id"),
        digest: ContentDigest::of_bytes(b""),
        headers: Headers::from([("session_ref".into(), header("session_ref"))]),
    };
    let account = AccountNames::derive("synthetic_account").unwrap();
    assert_eq!(
        decode_turn(&message, &account),
        Some(Ok(RunActivity {
            session_ref: "195525b9a0da4dd28bb9ce4e999404ce".into(),
            change: RunChange::Ended,
            epoch: String::new(),
            seq: 8192,
            run_id: None,
        }))
    );
    let mut named = message;
    named.headers.insert("run_id".into(), "run-named".into());
    let activity = decode_turn(&named, &account).unwrap().unwrap();
    assert_eq!(activity.run_id.as_deref(), Some("run-named"));
}

#[test]
fn only_exact_turn_events_are_read() {
    let good = turn(STARTED);
    for subject in [
        good.subject.replace("turn_started", "idle"),
        good.subject.replace(".v1", ".v2"),
        good.subject.replace("thalamus-harness", "broca"),
        format!("{}.prefrontal", good.subject),
    ] {
        let other = Message {
            subject,
            ..good.clone()
        };
        assert_eq!(decode_turn(&other, &account()), None, "{}", other.subject);
    }
    for id in [
        good.id.replace("turn_started", "turn_ended"),
        good.id.replace(":1", ":01"),
        good.id.replace(":1", ":"),
        good.id.replacen('1', "2", 1),
    ] {
        let bad = Message { id, ..good.clone() };
        assert!(
            matches!(decode_turn(&bad, &account()), Some(Err(_))),
            "{}",
            bad.id
        );
    }
    let mut unnamed = good;
    unnamed.headers.clear();
    assert!(matches!(decode_turn(&unnamed, &account()), Some(Err(_))));
}

#[derive(Default)]
struct Cursor {
    queue: VecDeque<Message>,
    acks: usize,
    terms: usize,
}

#[async_trait]
impl StreamCursor for Cursor {
    async fn next(&mut self) -> BusResult<Option<StreamDelivery>> {
        Ok(self.queue.pop_front().map(|message| StreamDelivery {
            message,
            stream_seq: 1,
            delivery_count: 1,
        }))
    }
    async fn ack(&mut self) -> BusResult<()> {
        self.acks += 1;
        Ok(())
    }
    async fn nak(&mut self, _: Duration) -> BusResult<()> {
        panic!("no run event is asked for again")
    }
    async fn term(&mut self, _: Option<&str>) -> BusResult<()> {
        self.terms += 1;
        Ok(())
    }
    async fn in_progress(&mut self) -> BusResult<()> {
        panic!("no run event extends its bound")
    }
}
impl EventCursor for Cursor {
    fn published_at_ms(&self) -> Option<i64> {
        Some(PUBLISHED_AT)
    }
}

#[derive(Default)]
struct Heard(Mutex<Vec<(RunChange, u64, i64)>>);
impl RunActivityListener for Heard {
    fn run_changed(&self, activity: &RunActivity, at_ms: i64) {
        self.0
            .lock()
            .unwrap()
            .push((activity.change, activity.seq, at_ms));
    }
}

#[tokio::test]
async fn both_runners_starts_and_ends_reach_the_listener_with_their_publish_time() {
    let filter = core_event_filter(&account()).unwrap();
    let mut malformed = turn(ENDED);
    malformed.id = "other".into();
    let messages = [
        turn(STARTED),
        turn(ENDED),
        malformed,
        broca("run.started", 3),
        broca("run.paused", 4),
        broca("run.ended", 5),
        broca("run.skipped", 6),
    ];
    let mut cursor = Cursor::default();
    for message in messages {
        assert!(filter.accepts(&message.subject), "{}", message.subject);
        cursor.queue.push_back(message);
    }
    let hub = BrocaRunEvents::default();
    let heard = Arc::new(Heard::default());
    hub.report_runs_to(heard.clone());
    while crate::bus::broca_run_events::consume_routed(&mut cursor, &hub, None, None, &account())
        .await
        .unwrap()
    {}
    assert_eq!((cursor.acks, cursor.terms), (6, 1));
    assert_eq!(
        *heard.0.lock().unwrap(),
        [
            (RunChange::Started, 1, PUBLISHED_AT),
            (RunChange::Ended, 2, PUBLISHED_AT),
            (RunChange::Started, 3, PUBLISHED_AT),
            (RunChange::Ended, 5, PUBLISHED_AT),
            (RunChange::Lost, 6, PUBLISHED_AT),
        ]
    );
}

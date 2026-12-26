use super::*;
use crate::bus::broca_run_events::{consume_routed, event_key, BrocaRunEvents};
use cortexkit_bus_trait::{ContentDigest, Headers, StreamDelivery};
use serde_json::json;
use std::collections::VecDeque;

#[derive(Debug, PartialEq)]
enum Settlement {
    Ack(usize),
    Nak(Duration),
    Term,
}

struct Cursor {
    queue: VecDeque<(Message, Vec<u8>)>,
    current: Option<Vec<u8>>,
    settled: Vec<Settlement>,
    completed: Arc<Mutex<Vec<String>>>,
    raw_headers: async_nats::HeaderMap,
    delivery_count: u64,
    published_at_ms: Option<i64>,
}
impl Cursor {
    fn new(messages: Vec<(Message, Vec<u8>)>, completed: Arc<Mutex<Vec<String>>>) -> Self {
        Self {
            queue: messages.into(),
            current: None,
            settled: Vec::new(),
            completed,
            raw_headers: Default::default(),
            delivery_count: 1,
            published_at_ms: None,
        }
    }
    fn settle(&mut self, value: Settlement) {
        self.current.take().expect("one settlement per delivery");
        self.settled.push(value);
    }
}
#[async_trait]
impl StreamCursor for Cursor {
    async fn next(&mut self) -> BusResult<Option<StreamDelivery>> {
        assert!(self.current.is_none());
        Ok(self.queue.pop_front().map(|(message, body)| {
            self.current = Some(body);
            StreamDelivery {
                message,
                stream_seq: 1,
                delivery_count: self.delivery_count,
            }
        }))
    }
    async fn ack(&mut self) -> BusResult<()> {
        let count = self.completed.lock().unwrap().len();
        self.settle(Settlement::Ack(count));
        Ok(())
    }
    async fn nak(&mut self, delay: Duration) -> BusResult<()> {
        self.settle(Settlement::Nak(delay));
        Ok(())
    }
    async fn term(&mut self, _: Option<&str>) -> BusResult<()> {
        self.settle(Settlement::Term);
        Ok(())
    }
    async fn in_progress(&mut self) -> BusResult<()> {
        panic!("settled without extending the read bound")
    }
}
impl EventCursor for Cursor {
    fn payload(&self) -> Option<&[u8]> {
        self.current.as_deref()
    }

    fn single_header(&self, name: &str) -> Option<&str> {
        crate::bus::event_cursor::single_nats_header(&self.raw_headers, name)
    }

    fn published_at_ms(&self) -> Option<i64> {
        self.published_at_ms
    }
}

struct Handler {
    calls: Arc<Mutex<Vec<String>>>,
    completed: Arc<Mutex<Vec<String>>>,
    result: Result<(), ReadFailure>,
    stall: bool,
}
impl Handler {
    async fn read(&self, key: &str) -> Result<(), ReadFailure> {
        self.calls.lock().unwrap().push(key.into());
        if self.stall {
            std::future::pending::<()>().await;
        }
        self.result.clone()?;
        self.completed.lock().unwrap().push(key.into());
        Ok(())
    }
}
#[async_trait]
impl EventReader for Handler {
    async fn late_result_ready(&self, provider: &str) -> Result<(), ReadFailure> {
        self.read(provider).await
    }
    async fn catalog_changed(&self) -> Result<(), ReadFailure> {
        self.read("catalog").await
    }
    async fn flow_owner_notice(&self, params: Value) -> Result<(), ReadFailure> {
        assert_eq!(params, json!({}));
        self.read("owner_notice").await
    }
    async fn flow_owner_cards(&self, _params: Value) -> Result<(), ReadFailure> {
        self.read(FLOW_OWNER_CARDS).await
    }
    async fn card_settled(&self) -> Result<(), ReadFailure> {
        self.read("consent").await
    }

    async fn plugin_access_changed(&self, event: PluginAccessChange) -> Result<(), ReadFailure> {
        assert_eq!(event.agent_id, "agent_0000000000000001");
        assert_eq!(event.package, "@cortexkit/plugin-notion");
        assert_eq!(event.message_id, "<message-id>");
        assert_eq!(event.title.as_deref(), Some("Notion workspace"));
        assert_eq!(
            event.summary.as_deref(),
            Some("Finds pages in a workspace.")
        );
        assert_eq!(event.state, PluginAccessState::Granted);
        assert!(event.grant_instance.is_none());
        assert!(event.cause.is_none());
        self.read(PLUGIN_ACCESS_CHANGED).await
    }

    async fn plugin_skills_changed(&self, payload: &[u8]) -> Result<(), ReadFailure> {
        assert_eq!(payload, INVENTORY_HINT);
        self.read(PLUGIN_SKILLS_CHANGED).await
    }

    async fn flow_version_changed(
        &self,
        message: &Message,
        payload: Option<&[u8]>,
    ) -> Result<(), ReadFailure> {
        let fetched = crate::flow_approvals::read_version_change(
            &crate::flow_approvals::fixture::revoked_fetcher(),
            message,
            payload,
        )
        .await
        .unwrap();
        assert_eq!(fetched.install_id, "daily-install");
        assert_eq!(fetched.state, crate::flow_approvals::VersionState::Revoked);
        self.read("flow_version_changed").await
    }
}
fn account() -> AccountNames {
    AccountNames::derive("reader_test").unwrap()
}
fn message(module: &str, name: &str, reader: Option<&str>, body: &[u8]) -> (Message, Vec<u8>) {
    let subject = match reader {
        Some(reader) => account()
            .event_subject_with_reader(module, name, 1, reader)
            .unwrap(),
        None => account().event_subject(module, name, 1).unwrap(),
    };
    let digest = ContentDigest::of_bytes(body);
    (
        Message {
            subject,
            id: "id".into(),
            digest,
            headers: Headers::from([("Ck-Content-Digest".into(), digest.to_string())]),
        },
        body.to_vec(),
    )
}
fn broca() -> (Message, Vec<u8>) {
    let (mut message, body) = message("broca", "run.started", None, b"");
    message.id = event_key("epoch", "run", 1, &message.subject, None);
    message.headers.extend(Headers::from([
        ("kind".into(), "run.started".into()),
        ("run_id".into(), "run".into()),
        ("epoch".into(), "epoch".into()),
        ("seq".into(), "1".into()),
        (
            "session_ref".into(),
            "0123456789abcdef0123456789abcdef".into(),
        ),
    ]));
    (message, body)
}
fn readers(result: Result<(), ReadFailure>, stall: bool) -> (Readers, Arc<Handler>) {
    let handler = Arc::new(Handler {
        calls: Arc::default(),
        completed: Arc::default(),
        result,
        stall,
    });
    (
        Readers {
            handler: handler.clone(),
            cadence: Arc::default(),
        },
        handler,
    )
}
const EVENTS: [(&str, &str, &str); 7] = [
    ("aft", "late_result_ready", "aft"),
    ("basal", "late_result_ready", "basal"),
    ("cerebellum", "late_result_ready", "cerebellum"),
    ("fusiform", "catalog_changed", "catalog"),
    ("fusiform", "catalog_trust", "catalog"),
    ("basal", "flow_owner_notice", "owner_notice"),
    ("cingulate", "card_settled", "consent"),
];

#[tokio::test]
async fn basal_flow_version_changed_claim_is_routed_and_verified_before_ack() {
    let (readers, handler) = readers(Ok(()), false);
    let (mut notice, payload) = crate::flow_approvals::fixture::revoked_notice();
    notice.subject = account()
        .event_subject("basal", crate::flow_approvals::VERSION_EVENT, 1)
        .unwrap();
    let mut cursor = Cursor::new(vec![(notice, payload)], handler.completed.clone());
    consume_routed(
        &mut cursor,
        &BrocaRunEvents::default(),
        None,
        Some(&readers),
        &account(),
    )
    .await
    .unwrap();
    assert_eq!(cursor.settled, [Settlement::Ack(1)]);
    assert_eq!(*handler.completed.lock().unwrap(), ["flow_version_changed"]);
}

#[tokio::test]
async fn routed_reads_ack_after_success_and_ignore_other_readers() {
    for (module, name, key) in EVENTS {
        for suffix in [None, Some(prefrontal_core::MODULE_ID), Some("broca")] {
            let (readers, handler) = readers(Ok(()), false);
            let mut cursor = Cursor::new(
                vec![message(module, name, suffix, b"{}")],
                handler.completed.clone(),
            );
            let hub = BrocaRunEvents::default();
            consume_routed(&mut cursor, &hub, None, Some(&readers), &account())
                .await
                .unwrap();
            let count = usize::from(suffix != Some("broca"));
            assert_eq!(cursor.settled, [Settlement::Ack(count)]);
            assert_eq!(handler.calls.lock().unwrap().len(), count);
            // The handler only notes these, so their loops keep their usual pace
            // until they have really read the source.
            let only_noted = matches!(key, "aft" | "basal" | "cerebellum" | "consent");
            assert_eq!(
                readers.cadence.poll_due(key, Duration::from_secs(300)),
                count == 0 || only_noted
            );
        }
    }
}

#[tokio::test]
async fn wakes_ignore_missing_wrong_digests_and_unexpected_bodies() {
    for (module, name, _) in EVENTS
        .into_iter()
        .filter(|(_, _, key)| *key != "owner_notice")
    {
        for digest in [None, Some("wrong")] {
            let (readers, handler) = readers(Ok(()), false);
            let (mut message, body) = message(module, name, None, b"not json; feed is ignored");
            message.headers.clear();
            if let Some(digest) = digest {
                message
                    .headers
                    .insert("Ck-Content-Digest".into(), digest.into());
            }
            let mut cursor = Cursor::new(vec![(message, body)], handler.completed.clone());
            consume_routed(
                &mut cursor,
                &BrocaRunEvents::default(),
                None,
                Some(&readers),
                &account(),
            )
            .await
            .unwrap();
            assert_eq!(cursor.settled, [Settlement::Ack(1)]);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn failed_or_timed_out_reads_nak_thirty_seconds_and_do_not_block_broca() {
    for (module, name, key) in EVENTS {
        for stall in [false, true] {
            let (readers, handler) = readers(Err(ReadFailure::Retry("unavailable".into())), stall);
            let mut cursor = Cursor::new(
                vec![message(module, name, None, b"{}"), broca()],
                handler.completed.clone(),
            );
            let hub = BrocaRunEvents::default();
            let start = Instant::now();
            consume_routed(&mut cursor, &hub, None, Some(&readers), &account())
                .await
                .unwrap();
            assert!(start.elapsed() <= READ_BOUND);
            assert_eq!(cursor.settled, [Settlement::Nak(Duration::from_secs(30))]);
            assert!(readers.cadence.poll_due(key, Duration::from_secs(300)));
            consume_routed(&mut cursor, &hub, None, Some(&readers), &account())
                .await
                .unwrap();
            assert_eq!(hub.health()["applied"], 1);
            assert_eq!(cursor.settled.len(), 2);
        }
    }
}

/// Automations sends the message about an arrived agent's automations once, and the agent's
/// move can go on much longer than a minute. Other events still end at the third attempt.
#[tokio::test]
async fn owner_cards_are_tried_again_for_a_day() {
    const MINUTE: i64 = 60_000;
    const DAY: i64 = 24 * 60 * MINUTE;
    let nak = |seconds| Settlement::Nak(Duration::from_secs(seconds));
    for (module, name, attempt, age_ms, expected) in [
        ("basal", FLOW_OWNER_CARDS, 1, 0, nak(30)),
        ("basal", FLOW_OWNER_CARDS, 2, MINUTE, nak(60)),
        ("basal", FLOW_OWNER_CARDS, 3, 2 * MINUTE, nak(120)),
        ("basal", FLOW_OWNER_CARDS, 4, 4 * MINUTE, nak(300)),
        ("basal", FLOW_OWNER_CARDS, 5, 9 * MINUTE, nak(600)),
        ("basal", FLOW_OWNER_CARDS, 148, DAY - MINUTE, nak(600)),
        ("basal", FLOW_OWNER_CARDS, 149, DAY, Settlement::Term),
        // Sent while this program was stopped for two days.
        ("basal", FLOW_OWNER_CARDS, 1, 2 * DAY, nak(30)),
        ("basal", "flow_owner_notice", 3, MINUTE, Settlement::Term),
    ] {
        let (readers, handler) = readers(Err(ReadFailure::Retry("still moving".into())), false);
        let mut cursor = Cursor::new(
            vec![message(module, name, None, b"{}")],
            handler.completed.clone(),
        );
        cursor.delivery_count = attempt;
        cursor.published_at_ms = Some(crate::clock::now_ms() - age_ms);
        consume_routed(
            &mut cursor,
            &BrocaRunEvents::default(),
            None,
            Some(&readers),
            &account(),
        )
        .await
        .unwrap();
        assert_eq!(cursor.settled, [expected], "{name}, attempt {attempt}");
    }
}

#[tokio::test]
async fn an_unplaceable_late_result_is_acked_without_serving_the_backstop() {
    let (readers, handler) = readers(
        Err(ReadFailure::Skipped("no saved late-result route")),
        false,
    );
    let mut cursor = Cursor::new(
        vec![message("aft", "late_result_ready", None, b"{}")],
        handler.completed.clone(),
    );
    consume_routed(
        &mut cursor,
        &BrocaRunEvents::default(),
        None,
        Some(&readers),
        &account(),
    )
    .await
    .unwrap();
    assert_eq!(cursor.settled, [Settlement::Ack(0)]);
    assert!(readers.cadence.poll_due("aft", Duration::from_secs(300)));
}

#[tokio::test]
async fn owner_notice_bad_digest_noncanonical_payload_or_refusal_terms_once() {
    for body in [b"{}".as_slice(), b"{ }", b"not json"] {
        for digest in [None, Some("wrong"), Some("valid")] {
            let dispatched = digest == Some("valid") && body == b"{}";
            let (readers, handler) = readers(Err(ReadFailure::Permanent), false);
            let (mut message, body) = message("basal", "flow_owner_notice", None, body);
            match digest {
                None => {
                    message.headers.clear();
                }
                Some("wrong") => {
                    message
                        .headers
                        .insert("Ck-Content-Digest".into(), "wrong".into());
                }
                _ => {}
            }
            let mut cursor = Cursor::new(vec![(message, body)], handler.completed.clone());
            consume_routed(
                &mut cursor,
                &BrocaRunEvents::default(),
                None,
                Some(&readers),
                &account(),
            )
            .await
            .unwrap();
            assert_eq!(cursor.settled, [Settlement::Term]);
            assert_eq!(handler.calls.lock().unwrap().len(), usize::from(dispatched));
        }
    }
}

#[test]
fn plugin_access_filter_accepts_only_the_unsuffixed_v1_event() {
    let filter = crate::bus::event_cursor::core_event_filter(&account()).unwrap();
    let subject = "ck.reader_test.event.plexus.plugin_access_changed.v1";
    assert!(filter.contains_exact(subject));
    assert!(filter.accepts(subject));
    for rejected in [
        format!("{subject}.{}", prefrontal_core::MODULE_ID),
        subject.replace(".event.", ".live."),
        subject.replace(".reader_test.", ".other_box."),
        subject.replace(".v1", ".v2"),
        subject.replace(".v1", ".v01"),
    ] {
        assert!(!filter.accepts(&rejected), "{rejected}");
    }
}

// The payload Service Connections' own recording carries.
const INVENTORY_HINT: &[u8] = br#"{"agent_id":"agent_0000000000000001","revision":"psr_4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945"}"#;

#[tokio::test]
async fn the_recorded_skills_change_routes_with_its_own_headers() {
    const BYTES: &[u8] =
        include_bytes!("../../../../../test-vectors/plexus-plugin-skills-v1/notice-publish.json");
    assert_eq!(
        ContentDigest::of_bytes(BYTES).to_string(),
        "c86e1d5cdb43e0151274a1fb338b34c9a6b534f367d11812bcab848dfc5f6f1f"
    );
    let capture: Value = serde_json::from_slice(BYTES).unwrap();
    let body: Vec<u8> = serde_json::from_value(capture["payload"].clone()).unwrap();
    assert_eq!(body, INVENTORY_HINT);
    let (readers, handler) = readers(Ok(()), false);
    let mut event = message("plexus", PLUGIN_SKILLS_CHANGED, None, &body);
    event.0.subject = capture["subject"].as_str().unwrap().into();
    let mut cursor = Cursor::new(vec![event], handler.completed.clone());
    for (key, values) in capture["headers"].as_object().unwrap() {
        for value in values.as_array().unwrap() {
            cursor
                .raw_headers
                .append(key.as_str(), value.as_str().unwrap());
        }
    }
    consume_routed(
        &mut cursor,
        &BrocaRunEvents::default(),
        None,
        Some(&readers),
        &AccountNames::derive("box_example").unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(cursor.settled, [Settlement::Ack(1)]);
    assert_eq!(*handler.completed.lock().unwrap(), [PLUGIN_SKILLS_CHANGED]);
}

#[tokio::test]
async fn inventory_hints_use_the_exact_subject_and_verified_payload_not_the_grant_handler() {
    let subject = "ck.reader_test.event.plexus.plugin_skills_changed.v1";
    let filter = crate::bus::event_cursor::core_event_filter(&account()).unwrap();
    assert!(filter.contains_exact(subject));
    for rejected in [
        format!("{subject}.prefrontal"),
        subject.replace(".v1", ".v2"),
        subject.replace(".plexus.", ".basal."),
        subject.replace(".reader_test.", ".other."),
    ] {
        assert!(!filter.accepts(&rejected), "{rejected}");
    }
    let digest = ContentDigest::of_bytes(INVENTORY_HINT).to_string();
    for (count, value, accepted) in [
        (1, digest.as_str(), true),
        (0, "", false),
        (2, digest.as_str(), false),
        (1, "wrong", false),
    ] {
        let (readers, handler) = readers(Ok(()), false);
        let event = message("plexus", PLUGIN_SKILLS_CHANGED, None, INVENTORY_HINT);
        assert_eq!(event.0.subject, subject);
        let mut cursor = Cursor::new(vec![event], handler.completed.clone());
        for _ in 0..count {
            cursor.raw_headers.append("Ck-Content-Digest", value);
        }
        consume_routed(
            &mut cursor,
            &BrocaRunEvents::default(),
            None,
            Some(&readers),
            &account(),
        )
        .await
        .unwrap();
        if accepted {
            assert_eq!(cursor.settled, [Settlement::Ack(1)]);
            assert_eq!(*handler.completed.lock().unwrap(), [PLUGIN_SKILLS_CHANGED]);
        } else {
            assert_eq!(cursor.settled, [Settlement::Term]);
            assert!(handler.calls.lock().unwrap().is_empty());
        }
    }
}

fn plugin_capture() -> ((Message, Vec<u8>), async_nats::HeaderMap) {
    const BYTES: &[u8] =
        include_bytes!("../../../../../test-vectors/plugin-access-changed-v1/notice-publish.json");
    assert_eq!(
        ContentDigest::of_bytes(BYTES).to_string(),
        "2eba31a471aeab7aafb858778f3472e9e2beec82cd7e38ed7c85f331808e135d"
    );
    let capture: Value = serde_json::from_slice(BYTES).unwrap();
    let body: Vec<u8> = serde_json::from_value(capture["payload"].clone()).unwrap();
    let mut headers = async_nats::HeaderMap::new();
    for key in ["Nats-Msg-Id", "Ck-Content-Digest", "agent", "package"] {
        let entries = capture["headers"][key].as_array().unwrap();
        assert_eq!(entries.len(), 1);
        headers.append(key, entries[0].as_str().unwrap());
    }
    let mut event = message("plexus", PLUGIN_ACCESS_CHANGED, None, &body);
    event.0.subject = capture["subject"].as_str().unwrap().into();
    (event, headers)
}

#[tokio::test]
async fn plugin_access_captured_event_routes_and_acks_after_the_handler() {
    let (readers, handler) = readers(Ok(()), false);
    let (event, headers) = plugin_capture();
    let mut cursor = Cursor::new(vec![event], handler.completed.clone());
    cursor.raw_headers = headers;
    consume_routed(
        &mut cursor,
        &BrocaRunEvents::default(),
        None,
        Some(&readers),
        &AccountNames::derive("box_example").unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(cursor.settled, [Settlement::Ack(1)]);
    assert_eq!(*handler.completed.lock().unwrap(), [PLUGIN_ACCESS_CHANGED]);
}

#[tokio::test]
async fn plugin_access_malformed_headers_and_bodies_terminate_without_calling_the_handler() {
    for key in ["Nats-Msg-Id", "Ck-Content-Digest", "agent", "package"] {
        assert_bad_plugin_capture(|_, headers| {
            let missing = std::mem::take(headers);
            for other in ["Nats-Msg-Id", "Ck-Content-Digest", "agent", "package"] {
                if key != other {
                    headers.insert(other, missing.get(other).unwrap().as_str());
                }
            }
        })
        .await;
        assert_bad_plugin_capture(|_, headers| headers.append(key, "duplicate")).await;
        assert_bad_plugin_capture(|_, headers| {
            let value = headers.get(key).unwrap().as_str().to_owned();
            headers.append(key, value.as_str());
        })
        .await;
    }
    for (key, value) in [
        ("Nats-Msg-Id", ""),
        ("Nats-Msg-Id", "white space"),
        ("Ck-Content-Digest", "wrong"),
        ("agent", "not the agent"),
        ("agent", "agent_0000000000000002"),
        ("package", "@/"),
        ("package", "@cortexkit/plugin-linear"),
    ] {
        assert_bad_plugin_capture(|_, headers| headers.insert(key, value)).await;
    }
    for body in ["not JSON", "{}", "{\"agent_id\":\"agent_0000000000000001\",\"package\":\"@cortexkit/plugin-notion\",\"state\":\"pending\"}"] {
        assert_bad_plugin_capture(|payload, headers| {
            *payload = body.as_bytes().to_vec();
            headers.insert("Ck-Content-Digest", ContentDigest::of_bytes(payload).to_string().as_str());
        }).await;
    }
    for (cause, instance) in [
        (None, Some("instance")),
        (Some("granted"), None),
        (Some("granted"), Some("")),
        (Some("unknown"), Some("instance")),
        (Some("revoked"), Some("instance")),
    ] {
        assert_bad_plugin_capture(|payload, headers| {
            let mut params: Value = serde_json::from_slice(payload).unwrap();
            if let Some(cause) = cause {
                params["cause"] = json!(cause);
            }
            if let Some(instance) = instance {
                params["grant_instance"] = json!(instance);
            }
            *payload = prefrontal_core_store::bus_outbox::canonical_body_bytes(&params).unwrap();
            headers.insert(
                "Ck-Content-Digest",
                ContentDigest::of_bytes(payload).to_string().as_str(),
            );
        })
        .await;
    }
    assert_bad_plugin_capture(|payload, headers| {
        *payload = vec![b' '; 4097];
        headers.insert(
            "Ck-Content-Digest",
            ContentDigest::of_bytes(payload).to_string().as_str(),
        );
    })
    .await;
}

async fn assert_bad_plugin_capture(edit: impl FnOnce(&mut Vec<u8>, &mut async_nats::HeaderMap)) {
    let (readers, handler) = readers(Ok(()), false);
    let (mut event, mut headers) = plugin_capture();
    edit(&mut event.1, &mut headers);
    let mut cursor = Cursor::new(vec![event], handler.completed.clone());
    cursor.raw_headers = headers;
    consume_routed(
        &mut cursor,
        &BrocaRunEvents::default(),
        None,
        Some(&readers),
        &AccountNames::derive("box_example").unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(cursor.settled, [Settlement::Term]);
    assert!(handler.calls.lock().unwrap().is_empty());
}

/// Read a recorded plugin access publication, with `edit` applied to its body.
fn read_plugin_publication(
    publication: &Value,
    edit: impl FnOnce(&mut Value),
) -> Result<PluginAccessChange, ReadFailure> {
    let recorded: Vec<u8> = serde_json::from_value(publication["payload"].clone()).unwrap();
    let mut body: Value = serde_json::from_slice(&recorded).unwrap();
    edit(&mut body);
    let payload = prefrontal_core_store::bus_outbox::canonical_body_bytes(&body).unwrap();
    let mut cursor = Cursor::new(Vec::new(), Arc::default());
    for key in ["Nats-Msg-Id", "agent", "package"] {
        let value = publication["headers"][key][0].as_str().unwrap();
        cursor.raw_headers.insert(key, value);
    }
    let digest = ContentDigest::of_bytes(&payload).to_string();
    cursor
        .raw_headers
        .insert("Ck-Content-Digest", digest.as_str());
    cursor.current = Some(payload);
    plugin_access::read(&cursor)
}

fn recorded_plugin_publications() -> Vec<(PluginAccessCause, Value)> {
    const GRANTS: &[u8] =
        include_bytes!("../../../../../test-vectors/plugin-access-changed-v1/grant-instances.json");
    const OFFER: &[u8] = include_bytes!(
        "../../../../../test-vectors/plugin-access-changed-v1/offer-change-publish.json"
    );
    let steps: Vec<Value> = serde_json::from_slice(GRANTS).unwrap();
    let publication = |label: &str| {
        steps.iter().find(|step| step["step"] == label).unwrap()["publication"].clone()
    };
    vec![
        (PluginAccessCause::Granted, publication("grant")),
        (PluginAccessCause::Revoked, publication("revoke")),
        (
            PluginAccessCause::ToolsChanged,
            serde_json::from_slice(OFFER).unwrap(),
        ),
    ]
}

fn read_answer(edit: impl FnOnce(&mut Value)) -> Result<PluginAccessChange, ReadFailure> {
    read_plugin_publication(&recorded_plugin_publications()[0].1, |body| {
        body["cause"] = json!("access_added");
        body["request_id"] = json!("request-1");
        body["permissions"] = json!(["workers:write"]);
        edit(body);
    })
}

#[test]
fn recorded_plugin_changes_read_the_same_whatever_the_request_members_hold() {
    for (cause, publication) in recorded_plugin_publications() {
        let recorded: Vec<u8> = serde_json::from_value(publication["payload"].clone()).unwrap();
        let body: Value = serde_json::from_slice(&recorded).unwrap();
        let change = read_plugin_publication(&publication, |_| {}).unwrap();
        assert_eq!(change.cause, Some(cause));
        assert_eq!(body["agent_id"], change.agent_id.as_str());
        assert_eq!(body["package"], change.package.as_str());
        assert_eq!(
            body["grant_instance"].as_str(),
            change.grant_instance.as_deref()
        );
        assert_eq!(body["title"].as_str(), change.title.as_deref());
        assert_eq!(body["summary"].as_str(), change.summary.as_deref());
        assert_eq!(change.request, None);

        let with_members = read_plugin_publication(&publication, |body| {
            body["request_id"] = json!(["not", "an id"]);
            body["permissions"] = json!({"not": "a list"});
        })
        .unwrap();
        assert_eq!(format!("{with_members:?}"), format!("{change:?}"));
    }
}

#[test]
fn an_access_answer_needs_a_usable_request_id_a_grant_and_its_instance() {
    for (name, cause) in [
        ("access_added", PluginAccessCause::AccessAdded),
        ("access_declined", PluginAccessCause::AccessDeclined),
    ] {
        let change = read_answer(|body| body["cause"] = json!(name)).unwrap();
        assert_eq!(change.cause, Some(cause));
        assert_eq!(
            change.request,
            Some(PluginAccessRequest {
                id: "request-1".into(),
                permissions: vec!["workers:write".into()],
            })
        );
        for request_id in [
            Value::Null,
            json!(7),
            json!(""),
            json!("two words"),
            json!("bell\u{7}"),
            json!("x".repeat(201)),
        ] {
            let result = read_answer(|body| {
                body["cause"] = json!(name);
                body["request_id"] = request_id.clone();
            });
            assert_eq!(result.unwrap_err(), ReadFailure::Permanent, "{request_id}");
        }
        for member in ["request_id", "grant_instance"] {
            let result = read_answer(|body| {
                body["cause"] = json!(name);
                body.as_object_mut().unwrap().remove(member);
            });
            assert_eq!(result.unwrap_err(), ReadFailure::Permanent, "{member}");
        }
        let result = read_answer(|body| {
            body["cause"] = json!(name);
            body["state"] = json!("none");
        });
        assert_eq!(result.unwrap_err(), ReadFailure::Permanent);
    }
    let longest = "x".repeat(200);
    let change = read_answer(|body| body["request_id"] = json!(longest)).unwrap();
    assert_eq!(change.request.unwrap().id, longest);
}

#[test]
fn unusable_permission_names_are_left_out_and_the_answer_stays() {
    let names = |permissions: Value| {
        read_answer(|body| body["permissions"] = permissions)
            .unwrap()
            .request
            .unwrap()
            .permissions
    };
    let longest = "x".repeat(160);
    assert_eq!(
        names(json!([
            "workers:write",
            "",
            " leading space",
            "trailing space ",
            "two  spaces",
            "tab\tinside",
            "line\nbreak",
            "back`tick",
            "quo\"te",
            "back\\slash",
            "caf\u{e9}",
            "del\u{7f}",
            "x".repeat(161),
            7,
            null,
            longest,
            "https://example.com/auth/drive.readonly",
            "!#[]~",
        ])),
        [
            "workers:write",
            longest.as_str(),
            "https://example.com/auth/drive.readonly",
            "!#[]~",
        ]
    );
    let words = [
        "Triage Issues",
        "Branches + Read and write",
        "Inspect Issues & Events or Triage Issues",
    ];
    assert_eq!(names(json!(words)), words);
    let many: Vec<String> = (1..=21).map(|n| format!("scope:{n}")).collect();
    assert_eq!(names(json!(many)), many[..20]);
    for none in [Value::Null, json!([]), json!("workers:write"), json!([" "])] {
        assert!(names(none.clone()).is_empty(), "{none}");
    }
    let missing = read_answer(|body| {
        body.as_object_mut().unwrap().remove("permissions");
    });
    assert!(missing.unwrap().request.unwrap().permissions.is_empty());
}

#[tokio::test(start_paused = true)]
async fn handled_event_lengthens_only_its_own_backstop() {
    let cadence = EventCadence::default();
    assert!(cadence.poll_due("aft", Duration::from_secs(300)));
    cadence.handled("aft");
    cadence.handled("consent");
    tokio::time::advance(Duration::from_secs(299)).await;
    assert!(!cadence.poll_due("aft", Duration::from_secs(300)));
    assert!(cadence.poll_due("basal", Duration::from_secs(300)));
    tokio::time::advance(Duration::from_secs(1)).await;
    assert!(cadence.poll_due("aft", Duration::from_secs(300)));
    assert!(!cadence.poll_due("consent", Duration::from_secs(600)));
    tokio::time::advance(Duration::from_secs(300)).await;
    assert!(cadence.poll_due("consent", Duration::from_secs(600)));
}

#[tokio::test(start_paused = true)]
async fn hints_for_one_source_are_one_and_a_failed_read_is_repeated_twice() {
    let cadence = EventCadence::default();
    let hints = &cadence.late_results;
    let failed = || Err(ReadFailure::Retry("unavailable".into()));
    let started = Instant::now();
    hints.note("aft");
    hints.note("aft");
    let hint = hints.next().await;
    assert_eq!(hint.source, "aft");
    assert!(futures_util::poll!(std::pin::pin!(hints.next())).is_pending());

    // News that comes in during a read needs a read of its own, at once.
    hints.note("aft");
    cadence.settle(hints, hint, failed());
    let hint = hints.next().await;
    assert_eq!(started.elapsed(), Duration::ZERO);
    assert!(cadence.poll_due("aft", Duration::from_secs(300)));

    cadence.settle(hints, hint, failed());
    let hint = hints.next().await;
    assert_eq!(started.elapsed(), RETRY_DELAY);
    cadence.settle(hints, hint, failed());
    let hint = hints.next().await;
    assert_eq!(started.elapsed(), RETRY_DELAY * 2);
    cadence.settle(hints, hint, failed());
    let third = tokio::time::timeout(RETRY_DELAY * 4, hints.next()).await;
    assert!(
        third.is_err(),
        "the regular pass covers a source that stays silent"
    );
    assert!(cadence.poll_due("aft", Duration::from_secs(300)));

    hints.note("aft");
    let hint = hints.next().await;
    cadence.settle(hints, hint, Ok(()));
    assert!(!cadence.poll_due("aft", Duration::from_secs(300)));
}

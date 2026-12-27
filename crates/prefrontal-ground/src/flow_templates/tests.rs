use super::*;
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};
use serde_json::{json, Value};

fn fixture() -> (ScratchDir, AlfonsoCoreStore) {
    let dir = ScratchDir::new("template-reconciliation");
    let store = open_migrated_for_tests(&dev_descriptor(
        "template-reconciliation",
        dir.join("store.sqlite").to_string_lossy(),
    ))
    .unwrap();
    (dir, store)
}
fn record(id: &str, seq: i64) -> InstanceRecord {
    InstanceRecord {
        flow_id: id.into(),
        template: "watch".into(),
        version: 1,
        agent_id: "agent_head".into(),
        expires_at: Some(1000),
        seq,
        params: None,
        next_fire_at_ms: None,
        fire_is_due: false,
    }
}

#[test]
fn template_restart_applies_snapshot_then_buffered_events_above_its_seq_and_ends_absent() {
    let (_dir, store) = fixture();
    store
        .flow_template_apply_event(InstanceEvent::Created, &record("absent", 1), 10)
        .unwrap();
    store
        .flow_template_apply_event(InstanceEvent::Created, &record("present", 1), 10)
        .unwrap();
    let mut newest = record("present", 5);
    newest.expires_at = Some(2000);
    finish_reconciliation(
        &store,
        Ok(LiveReply {
            instances: vec![record("present", 3)],
            ..LiveReply::default()
        }),
        vec![
            (InstanceEvent::Ended, record("present", 2)),
            (InstanceEvent::Ended, record("present", 3)),
            (InstanceEvent::Extended, newest.clone()),
            (InstanceEvent::Created, record("after-snapshot", 1)),
        ],
        20,
    )
    .unwrap();
    assert_eq!(
        store
            .flow_template_instance("present")
            .unwrap()
            .unwrap()
            .record,
        newest
    );
    assert_eq!(
        store
            .flow_template_instance("present")
            .unwrap()
            .unwrap()
            .state,
        "live"
    );
    assert_eq!(
        store
            .flow_template_instance("absent")
            .unwrap()
            .unwrap()
            .state,
        "ended"
    );
    assert_eq!(
        store
            .flow_template_instance("after-snapshot")
            .unwrap()
            .unwrap()
            .state,
        "live"
    );
}

#[test]
fn template_live_reader_keeps_bad_rows_and_accepts_both_forms_of_no_end() {
    let (_dir, store) = fixture();
    for id in ["unreadable", "absent", "no-end"] {
        store
            .flow_template_apply_event(InstanceEvent::Created, &record(id, 1), 0)
            .unwrap();
    }
    let unreadable = store.flow_template_instance("unreadable").unwrap().unwrap();
    let mut broken = serde_json::to_value(record("unreadable", 2)).unwrap();
    broken["expires_at"] = json!("bad date");
    let mut no_end = serde_json::to_value(record("no-end", 2)).unwrap();
    no_end["expires_at"] = Value::Null;
    let mut missing = serde_json::to_value(record("missing-end", 1)).unwrap();
    missing.as_object_mut().unwrap().remove("expires_at");
    let snapshot = serde_json::from_value(json!({"instances": [broken, no_end, missing]})).unwrap();
    finish_reconciliation(&store, Ok(snapshot), vec![], 10).unwrap();

    assert_eq!(
        store.flow_template_instance("unreadable").unwrap().unwrap(),
        unreadable
    );
    assert_eq!(
        store
            .flow_template_instance("absent")
            .unwrap()
            .unwrap()
            .state,
        "ended"
    );
    for id in ["no-end", "missing-end"] {
        let row = store.flow_template_instance(id).unwrap().unwrap();
        assert_eq!(row.record.expires_at, None);
        assert!(serde_json::to_value(row.record)
            .unwrap()
            .get("expires_at")
            .is_none());
    }
    let dated = record("no-end", 3);
    let snapshot = serde_json::from_value(json!({"instances": [null, {}, dated]})).unwrap();
    finish_reconciliation(&store, Ok(snapshot), vec![], 11).unwrap();
    assert_eq!(
        store
            .flow_template_instance("missing-end")
            .unwrap()
            .unwrap()
            .state,
        "live"
    );
    assert_eq!(
        store
            .flow_template_instance("no-end")
            .unwrap()
            .unwrap()
            .record
            .expires_at,
        Some(1000)
    );
}

#[test]
fn template_restart_unserved_snapshot_keeps_rows_and_applies_buffered_events() {
    let (_dir, store) = fixture();
    store
        .flow_template_apply_event(InstanceEvent::Created, &record("keep", 1), 10)
        .unwrap();
    finish_reconciliation(
        &store,
        Err(BasalCoreError::Refused(subc_protocol::ErrorBody::new(
            "unknown_method",
            "not served yet",
        ))),
        vec![(InstanceEvent::Created, record("buffered", 1))],
        20,
    )
    .unwrap();
    assert_eq!(
        store.flow_template_instance("keep").unwrap().unwrap().state,
        "live"
    );
    assert_eq!(
        store
            .flow_template_instance("buffered")
            .unwrap()
            .unwrap()
            .state,
        "live"
    );
}

fn captured() -> Value {
    serde_json::from_str(include_str!(
        "../../../../test-vectors/templates/lifecycle.json"
    ))
    .unwrap()
}
fn captured_event(index: usize) -> Value {
    captured()["events"][index].clone()
}
fn reply_value(event: &Value) -> Value {
    serde_json::from_str(event["events_get_reply"].as_str().unwrap()).unwrap()
}
/// The record a body leaves in the store. An explicit `next_fire_at_ms: null`
/// clears the column, and a stored NULL reads back as absent.
fn body_record(event: &Value) -> InstanceRecord {
    let mut record: InstanceRecord =
        serde_json::from_str(reply_value(event)["body"].as_str().unwrap()).unwrap();
    record.next_fire_at_ms = record.next_fire_at_ms.flatten().map(Some);
    record
}
fn captured_live() -> LiveReply {
    serde_json::from_str(captured()["live"]["reply"].as_str().unwrap()).unwrap()
}
/// A captured notice as core's EVENT durable delivers it: the bus backend has
/// already moved `Nats-Msg-Id` and `Ck-Content-Digest` into the message id and
/// digest, leaving the instance headers.
fn notice_message(event: &Value) -> Message {
    let mut headers = cortexkit_bus_trait::Headers::new();
    for (name, value) in event["headers"].as_object().unwrap() {
        headers.insert(name.clone(), value.as_str().unwrap().into());
    }
    assert_eq!(event["payload"], "", "notices carry no payload");
    Message {
        subject: event["subject"].as_str().unwrap().into(),
        id: headers.remove("Nats-Msg-Id").unwrap(),
        digest: headers
            .remove("Ck-Content-Digest")
            .unwrap()
            .parse()
            .unwrap(),
        headers,
    }
}
/// The account the captured subjects are published in (`ck.account.event...`).
fn account() -> AccountNames {
    AccountNames::derive("account").unwrap()
}
fn event_of(message: &Message) -> InstanceEvent {
    lifecycle_event(&message.subject, &account()).unwrap()
}
struct EventFetcher {
    calls: std::sync::Mutex<Vec<(String, module_events::EventsGetRequest)>>,
    reply: Result<Value, module_events::FetchError>,
}
#[async_trait::async_trait]
impl BodyFetcher for EventFetcher {
    async fn events_get(
        &self,
        module: &str,
        request: &module_events::EventsGetRequest,
    ) -> Result<module_events::EventBody, module_events::FetchError> {
        self.calls
            .lock()
            .unwrap()
            .push((module.into(), request.clone()));
        self.reply.clone().and_then(|value| {
            serde_json::from_value(value)
                .map_err(|e| module_events::FetchError::Unavailable(e.to_string()))
        })
    }
}
fn event_fetcher(reply: Result<Value, module_events::FetchError>) -> EventFetcher {
    EventFetcher {
        calls: std::sync::Mutex::new(Vec::new()),
        reply,
    }
}
fn notice(event: &Value) -> InstanceNotice {
    let message = notice_message(event);
    decode(&message, event_of(&message)).unwrap()
}

#[test]
fn template_event_and_snapshot_shapes_match_basal_captures() {
    let v = captured();
    let live = captured_live();
    assert_eq!(
        serde_json::to_value(live).unwrap(),
        serde_json::from_str::<Value>(v["live"]["reply"].as_str().unwrap()).unwrap()
    );
    for event in v["events"].as_array().unwrap() {
        let notice = notice(event);
        let record = body_record(event);
        assert_eq!(notice.flow_id, record.flow_id);
        assert_eq!(notice.agent_id, record.agent_id);
        assert_eq!(notice.seq, record.seq);
        let reply = reply_value(event);
        assert_eq!(notice.event.name(), reply["event_name"].as_str().unwrap());
    }
    assert!(body_record(&v["events"][2]).params.is_some());
}

/// Recorded by the Automations module: a dated copy, and one that goes on until somebody ends it.
#[tokio::test]
async fn a_copy_without_an_end_lives_until_it_is_ended() {
    let recording: Value = serde_json::from_str(include_str!(
        "../../../../test-vectors/basal-template-instance-ongoing-v1/lifecycle.json"
    ))
    .unwrap();
    let events = recording["events"].as_array().unwrap();
    let ongoing = body_record(&events[1]).flow_id;
    let row = |store: &AlfonsoCoreStore, id: &str| store.flow_template_instance(id).unwrap();

    let (_dir, store) = fixture();
    let mut states = Vec::new();
    for event in events {
        let expected = body_record(event);
        let fetcher = event_fetcher(Ok(reply_value(event)));
        assert_eq!(
            consume_notice(&store, &fetcher, &notice(event), 1, 1_777_593_600_000).await,
            NoticeOutcome::Applied
        );
        assert_eq!(
            serde_json::to_string(&fetcher.calls.lock().unwrap()[0].1).unwrap(),
            event["events_get_request"].as_str().unwrap()
        );
        let stored = row(&store, &expected.flow_id).unwrap();
        assert_eq!(stored.record, expected);
        assert_eq!(
            stored.record.expires_at.is_none(),
            stored.record.flow_id == ongoing
        );
        states.push(stored.state);
    }
    assert_eq!(states, ["live", "live", "live", "expired", "live", "ended"]);

    let (_dir, store) = fixture();
    let live = serde_json::from_str(recording["live"]["reply"].as_str().unwrap()).unwrap();
    finish_reconciliation(&store, Ok(live), Vec::new(), 1_777_593_600_000).unwrap();
    // Long after the dated copy's end, the ongoing one is still there.
    store.flow_template_expire(1_877_593_660_000).unwrap();
    let copy = row(&store, &ongoing).unwrap();
    assert_eq!(
        (copy.state.as_str(), copy.record.expires_at),
        ("live", None)
    );
    assert_eq!(copy.record.params, Some(json!({"note": "ongoing"})));
}

#[tokio::test]
async fn template_stale_seq_notice_is_dropped_without_fetch() {
    let (_dir, store) = fixture();
    let current = body_record(&captured_event(1));
    store
        .flow_template_apply_event(InstanceEvent::Extended, &current, 10)
        .unwrap();
    let fetcher = event_fetcher(Err(module_events::FetchError::Refused(
        subc_protocol::ErrorBody::new("event_not_visible", "event not visible"),
    )));
    for event in [captured_event(0), captured_event(1)] {
        assert_eq!(
            consume_notice(&store, &fetcher, &notice(&event), 1, 20).await,
            NoticeOutcome::Dropped
        );
    }
    assert!(fetcher.calls.lock().unwrap().is_empty());
    assert_eq!(
        store
            .flow_template_instance(&current.flow_id)
            .unwrap()
            .unwrap()
            .record
            .seq,
        current.seq
    );
}

#[tokio::test]
async fn template_notice_fetched_and_applied_after_verified_body() {
    let (_dir, store) = fixture();
    let event = captured_event(0);
    let expected = body_record(&event);
    let fetcher = event_fetcher(Ok(reply_value(&event)));
    assert_eq!(
        consume_notice(&store, &fetcher, &notice(&event), 1, 20).await,
        NoticeOutcome::Applied
    );
    let row = store
        .flow_template_instance(&expected.flow_id)
        .unwrap()
        .unwrap();
    assert_eq!(row.record, expected);
    assert_eq!(row.state, "live");
    let calls = fetcher.calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0, "basal");
    assert_eq!(
        serde_json::to_string(&calls[0].1).unwrap(),
        event["events_get_request"].as_str().unwrap()
    );
}

#[tokio::test]
async fn template_fire_time_created_body_matches_basal_capture() {
    let (_dir, store) = fixture();
    let file_body = include_str!(
        "../../../../test-vectors/basal-template-instance-fire-time-v1/created-event-body.json"
    );
    // The fixture's final newline is a text-file terminator, not part of
    // the canonical JSON body in the event response.
    let body = file_body.trim_end_matches('\n');
    let expected: InstanceRecord = serde_json::from_str(body).unwrap();
    assert_eq!(expected.next_fire_at_ms, Some(Some(1_777_597_200_000)));
    // remind-at v5 marks its fire time as a due date.
    assert!(expected.fire_is_due);
    let mut event = captured_event(0);
    use sha2::{Digest, Sha256};
    let digest = format!("{:x}", Sha256::digest(body.as_bytes()));
    let key = format!("{}:{}", expected.flow_id, expected.seq);
    event["headers"]["Ck-Content-Digest"] = json!(digest);
    event["headers"]["Nats-Msg-Id"] = json!(key);
    event["headers"]["flow_id"] = json!(expected.flow_id);
    event["headers"]["agent"] = json!(expected.agent_id);
    event["headers"]["seq"] = json!(expected.seq.to_string());
    let fetcher = event_fetcher(Ok(
        json!({"body":body,"digest":digest,"event_key":key,"event_name":"flow_instance_created","published_at":20}),
    ));
    assert_eq!(
        fetch_instance(&store, &fetcher, &notice(&event))
            .await
            .unwrap(),
        Some(expected.clone())
    );
    assert_eq!(
        consume_notice(&store, &fetcher, &notice(&event), 1, 20).await,
        NoticeOutcome::Applied
    );
    assert_eq!(
        store
            .flow_template_instance(&expected.flow_id)
            .unwrap()
            .unwrap()
            .record,
        expected
    );
    let sums =
        include_str!("../../../../test-vectors/basal-template-instance-fire-time-v1/SHA256SUMS");
    for (name, bytes) in [
        ("created-event-body.json", file_body.as_bytes()),
        ("instantiate-reply.json", include_bytes!("../../../../test-vectors/basal-template-instance-fire-time-v1/instantiate-reply.json").as_slice()),
    ] {
        assert!(sums.lines().any(|line| line == format!("{:x}  {name}", Sha256::digest(bytes))));
    }
}

#[tokio::test]
async fn template_fire_time_rescheduled_body_advances_stored_schedule() {
    let (_dir, store) = fixture();
    let file_body = include_str!(
        "../../../../test-vectors/basal-template-instance-fire-time-v1/rescheduled-event-body.json"
    );
    let body = file_body.trim_end_matches('\n');
    let expected: InstanceRecord = serde_json::from_str(body).unwrap();
    assert_eq!(expected.seq, 1_777_593_660_000);
    assert_eq!(expected.next_fire_at_ms, Some(Some(1_777_593_720_000)));
    assert!(!expected.fire_is_due);
    let initial = InstanceRecord {
        seq: 1,
        expires_at: Some(1_777_597_140_000),
        next_fire_at_ms: Some(Some(1_777_593_660_000)),
        ..expected.clone()
    };
    store
        .flow_template_apply_event(InstanceEvent::Created, &initial, 20)
        .unwrap();

    let mut event = captured_event(0);
    use sha2::{Digest, Sha256};
    let digest = format!("{:x}", Sha256::digest(body.as_bytes()));
    let key = format!("{}:{}", expected.flow_id, expected.seq);
    event["subject"] = json!(account()
        .event_subject("basal", "flow_instance_rescheduled", 1)
        .unwrap());
    event["headers"]["Ck-Content-Digest"] = json!(digest);
    event["headers"]["Nats-Msg-Id"] = json!(key);
    event["headers"]["flow_id"] = json!(expected.flow_id);
    event["headers"]["agent"] = json!(expected.agent_id);
    event["headers"]["seq"] = json!(expected.seq.to_string());
    let fetcher = event_fetcher(Ok(
        json!({"body":body,"digest":digest,"event_key":key,"event_name":"flow_instance_rescheduled","published_at":20}),
    ));
    assert_eq!(
        consume_notice(&store, &fetcher, &notice(&event), 1, 20).await,
        NoticeOutcome::Applied
    );
    let row = store
        .flow_template_instance(&expected.flow_id)
        .unwrap()
        .unwrap();
    assert_eq!(row.state, "live");
    assert_eq!(row.record, expected);
    assert_eq!(row.record.expires_at, Some(1_777_597_200_000));
    let sums =
        include_str!("../../../../test-vectors/basal-template-instance-fire-time-v1/SHA256SUMS");
    assert!(sums.lines().any(|line| line
        == format!(
            "{:x}  rescheduled-event-body.json",
            Sha256::digest(file_body.as_bytes())
        )));
}

#[test]
fn template_rescheduled_subject_routes_but_other_basal_subjects_do_not() {
    let subject = account()
        .event_subject("basal", "flow_instance_rescheduled", 1)
        .unwrap();
    assert_eq!(
        lifecycle_event(&subject, &account()).map(InstanceEvent::name),
        Some("flow_instance_rescheduled")
    );
    for subject in [
        account()
            .event_subject("basal", "flow_instance_updated", 1)
            .unwrap(),
        account()
            .event_subject("basal", "flow_instance_rescheduled", 2)
            .unwrap(),
    ] {
        assert_eq!(lifecycle_event(&subject, &account()), None);
    }
}

fn fire_time_notice(body: &Value, event: InstanceEvent) -> (Value, EventFetcher) {
    use sha2::{Digest, Sha256};
    let body_text = body.to_string();
    let digest = format!("{:x}", Sha256::digest(body_text.as_bytes()));
    let key = format!("{}:{}", body["flow_id"].as_str().unwrap(), body["seq"]);
    let mut captured = captured_event(0);
    captured["subject"] = json!(account().event_subject("basal", event.name(), 1).unwrap());
    captured["headers"]["Ck-Content-Digest"] = json!(digest);
    captured["headers"]["Nats-Msg-Id"] = json!(key);
    captured["headers"]["flow_id"] = body["flow_id"].clone();
    captured["headers"]["agent"] = body["agent_id"].clone();
    captured["headers"]["seq"] = json!(body["seq"].as_i64().unwrap().to_string());
    let fetcher = event_fetcher(Ok(json!({
        "body":body_text,"digest":digest,"event_key":key,
        "event_name":event.name(),"published_at":20
    })));
    (captured, fetcher)
}

#[tokio::test]
async fn template_board_dates_only_due_fires_and_poll_reschedules_stay_out_of_later() {
    use prefrontal_core::rooms::{
        BoardEtaSource, BoardLaneElement, BoardUpdateInput, RoomIdentity,
    };
    use prefrontal_core_store::agent_registry::AgentRole;
    let now = 1_777_000_000_000;
    for (template, due) in [
        ("remind-at", Some(true)),
        ("watch-file", Some(false)),
        ("watch-git", None),
    ] {
        let (_dir, store) = fixture();
        let owner = RoomIdentity::new("opencode", "fire-due-owner");
        let mut body: Value = serde_json::from_str(include_str!(
            "../../../../test-vectors/basal-template-instance-fire-time-v1/created-event-body.json"
        ))
        .unwrap();
        body["template"] = json!(template);
        // An older Basal sends no flag at all; that must read as not due.
        match due {
            Some(due) => body["fire_is_due"] = json!(due),
            None => {
                body.as_object_mut().unwrap().remove("fire_is_due");
            }
        }
        let agent = body["agent_id"].as_str().unwrap();
        store
            .seed_board_agent_for_tests(agent, &owner, AgentRole::Head)
            .unwrap();
        let (event, fetcher) = fire_time_notice(&body, InstanceEvent::Created);
        assert_eq!(
            consume_notice(&store, &fetcher, &notice(&event), 1, now).await,
            NoticeOutcome::Applied
        );
        let flow_id = body["flow_id"].as_str().unwrap();
        assert_eq!(
            store
                .flow_template_instance(flow_id)
                .unwrap()
                .unwrap()
                .record
                .fire_is_due,
            due.unwrap_or(false)
        );
        let update = store.board_owner_update(&owner, &BoardUpdateInput {
            ops: vec![json!({"op":"lane","lane":{"title":"Flow wait","status":"Waiting","items":[{
                "text":"Receive flow result","state":"blocked","wait":{"ref":format!("flow:{flow_id}")}
            }]}})],
            now: Some(now),
        }).unwrap();
        assert_eq!(update.refused_count, 0, "{template}: {update:?}");
        let state = || {
            store
                .board_agent_state_with_change_seq(agent, now)
                .unwrap()
                .1
        };
        let render = |state| {
            crate::board_render::dispatch(
                "board.render",
                &json!({
                    "args":{"verb":"show"},"reply":{"state":state},"now_ms":now
                }),
            )
            .unwrap()["rendered_text"]
                .as_str()
                .unwrap()
                .to_owned()
        };
        let first = state();
        let BoardLaneElement::Lane(lane) = &first.lane_blocks[0] else {
            panic!("expected flow lane")
        };
        assert_eq!(
            lane.items[0].eta_ms,
            due.filter(|due| *due).map(|_| 1_777_597_200_000),
            "{template}"
        );
        assert_eq!(
            lane.items[0].eta_source,
            due.filter(|due| *due).map(|_| BoardEtaSource::Wait),
            "{template}"
        );
        let text = render(first);
        assert_eq!(
            text.contains("next date"),
            due == Some(true),
            "{template}: {text}"
        );
        assert_eq!(
            text.contains("Receive flow result"),
            due != Some(true),
            "{template}: {text}"
        );

        let mut rescheduled: Value = serde_json::from_str(include_str!(
            "../../../../test-vectors/basal-template-instance-fire-time-v1/rescheduled-event-body.json"
        )).unwrap();
        rescheduled["template"] = json!(template);
        rescheduled["flow_id"] = body["flow_id"].clone();
        rescheduled["version"] = body["version"].clone();
        rescheduled["fire_is_due"] = json!(false);
        let (event, fetcher) = fire_time_notice(&rescheduled, InstanceEvent::Rescheduled);
        assert_eq!(
            consume_notice(&store, &fetcher, &notice(&event), 1, now).await,
            NoticeOutcome::Applied
        );
        let next = state();
        let BoardLaneElement::Lane(lane) = &next.lane_blocks[0] else {
            panic!("expected flow lane")
        };
        assert_eq!(lane.items[0].eta_ms, None, "{template}");
        assert_eq!(lane.items[0].eta_source, None, "{template}");
        let text = render(next);
        assert!(text.contains("Receive flow result"), "{template}: {text}");
        assert!(!text.contains("next date"), "{template}: {text}");
    }
}

#[tokio::test]
async fn template_notice_body_digest_mismatch_is_refused_and_retained_for_retry() {
    let (_dir, store) = fixture();
    let event = captured_event(0);
    let mut reply = reply_value(&event);
    let mut body: Value = serde_json::from_str(reply["body"].as_str().unwrap()).unwrap();
    body["version"] = json!(999);
    reply["body"] = json!(body.to_string());
    let fetcher = event_fetcher(Ok(reply));
    let instance = notice(&event);
    assert_eq!(
        consume_notice(&store, &fetcher, &instance, 1, 20).await,
        NoticeOutcome::Retry
    );
    assert!(store
        .flow_template_instance(&instance.flow_id)
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn template_notice_reply_digest_mismatch_is_refused() {
    let (_dir, store) = fixture();
    let event = captured_event(0);
    let mut reply = reply_value(&event);
    reply["digest"] = json!("0".repeat(64));
    let fetcher = event_fetcher(Ok(reply));
    let instance = notice(&event);
    assert_eq!(
        consume_notice(&store, &fetcher, &instance, 1, 20).await,
        NoticeOutcome::Retry
    );
    assert!(store
        .flow_template_instance(&instance.flow_id)
        .unwrap()
        .is_none());
}

/// A notice's attempt count is its retry budget: below the limit a refused
/// body is retried, at the limit it is handed to the snapshot reconcile. An
/// unserved snapshot then keeps the retained row rather than ending it.
#[tokio::test]
async fn template_notice_refusals_retry_then_reconcile_and_unserved_snapshot_keeps_rows() {
    let (_dir, store) = fixture();
    let held = body_record(&captured_event(0));
    store
        .flow_template_apply_event(InstanceEvent::Created, &held, 10)
        .unwrap();
    let fetcher = event_fetcher(Err(module_events::FetchError::Refused(
        subc_protocol::ErrorBody::new("event_not_visible", "event not visible"),
    )));
    let instance = notice(&captured_event(1));
    for count in 1..=module_events::FETCH_ATTEMPT_LIMIT {
        let expected = if count == module_events::FETCH_ATTEMPT_LIMIT {
            NoticeOutcome::Reconcile
        } else {
            NoticeOutcome::Retry
        };
        assert_eq!(
            consume_notice(&store, &fetcher, &instance, count, 20).await,
            expected
        );
        assert_eq!(
            store
                .flow_template_instance(&held.flow_id)
                .unwrap()
                .unwrap()
                .record
                .seq,
            held.seq
        );
    }
    finish_reconciliation(
        &store,
        Err(BasalCoreError::Refused(subc_protocol::ErrorBody::new(
            "unknown_method",
            "not served",
        ))),
        Vec::new(),
        100,
    )
    .unwrap();
    assert_eq!(
        store
            .flow_template_instance(&held.flow_id)
            .unwrap()
            .unwrap()
            .state,
        "live"
    );
    let live = captured_live();
    let mut expected = live.instances[0].clone();
    // A stored NULL fire time reads back as absent.
    expected.next_fire_at_ms = expected.next_fire_at_ms.flatten().map(Some);
    finish_reconciliation(&store, Ok(live), Vec::new(), 102).unwrap();
    assert_eq!(
        store
            .flow_template_instance(&held.flow_id)
            .unwrap()
            .unwrap()
            .record,
        expected
    );
}

#[tokio::test]
async fn template_event_name_mismatch_is_logged_and_dropped_without_application() {
    let (_dir, store) = fixture();
    let event = captured_event(0);
    let fetcher = event_fetcher(Err(module_events::FetchError::Refused(
        subc_protocol::ErrorBody::new(
            "event_name_mismatch",
            "event_name mismatch: expected flow_instance_created, got flow_instance_ended",
        ),
    )));
    assert_eq!(
        consume_notice(&store, &fetcher, &notice(&event), 1, 20).await,
        NoticeOutcome::Dropped
    );
    assert_eq!(fetcher.calls.lock().unwrap().len(), 1);
    assert!(store
        .flow_template_instance(event["headers"]["flow_id"].as_str().unwrap())
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn template_notice_body_identity_mismatch_is_refused() {
    let (_dir, store) = fixture();
    let mut event = captured_event(0);
    event["headers"]["agent"] = json!("another_agent");
    let fetcher = event_fetcher(Ok(reply_value(&event)));
    let instance = notice(&event);
    assert_eq!(
        consume_notice(&store, &fetcher, &instance, 1, 20).await,
        NoticeOutcome::Retry
    );
    assert!(store
        .flow_template_instance(&instance.flow_id)
        .unwrap()
        .is_none());
}

/// A notice that the snapshot already covers arrives after it: its sequence is
/// at or below the reconciled row's, so it is dropped without fetching a body
/// the publisher may have retired.
#[tokio::test]
async fn template_snapshot_watermark_drops_later_notice_without_fetch() {
    let (_dir, store) = fixture();
    let live = captured_live();
    let expected = live.instances[0].clone();
    let fetcher = event_fetcher(Err(module_events::FetchError::Unavailable(
        "body retired".into(),
    )));
    finish_reconciliation(&store, Ok(live), Vec::new(), 20).unwrap();
    for event in [captured_event(0), captured_event(1)] {
        assert_eq!(
            consume_notice(&store, &fetcher, &notice(&event), 1, 20).await,
            NoticeOutcome::Dropped
        );
    }
    assert!(fetcher.calls.lock().unwrap().is_empty());
    assert_eq!(
        store
            .flow_template_instance(&expected.flow_id)
            .unwrap()
            .unwrap()
            .record
            .seq,
        expected.seq
    );
}

struct CoreWire {
    sent: std::sync::Mutex<Vec<Value>>,
    reply_bytes: String,
}
impl crate::flow_relay::FlowRoute for CoreWire {
    fn call(
        &self,
        body: Vec<u8>,
    ) -> crate::BoxFuture<'_, Result<Vec<u8>, crate::flow_relay::FlowCallFailure>> {
        Box::pin(async move {
            self.sent
                .lock()
                .unwrap()
                .push(serde_json::from_slice(&body).unwrap());
            Ok(format!("{{\"result\":{}}}", self.reply_bytes).into_bytes())
        })
    }
    fn close(&self) -> crate::BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}
struct CoreDialer(Arc<CoreWire>);
impl crate::basal_core_client::BasalCoreDialer for CoreDialer {
    fn open_core(
        &self,
    ) -> crate::BoxFuture<
        '_,
        Result<Arc<dyn crate::flow_relay::FlowRoute>, crate::route_open::RouteOpenFailure>,
    > {
        Box::pin(async move { Ok(self.0.clone() as Arc<dyn crate::flow_relay::FlowRoute>) })
    }
}
fn core_client(reply: &str) -> (BasalCoreClient, Arc<CoreWire>) {
    let wire = Arc::new(CoreWire {
        sent: std::sync::Mutex::new(Vec::new()),
        reply_bytes: reply.into(),
    });
    let client = BasalCoreClient::new(Arc::new(CoreDialer(wire.clone())));
    (client, wire)
}

#[tokio::test]
async fn template_live_call_preserves_bound_params_for_scope_reconciliation() {
    let v = captured();
    let mut live: Value = serde_json::from_str(v["live"]["reply"].as_str().unwrap()).unwrap();
    live["instances"][0]["params"] = json!({"module":"synapse"});
    let (client, _wire) = core_client(&live.to_string());
    let reply = client.instance_live().await.unwrap();
    assert_eq!(reply.instances[0].params, Some(json!({"module":"synapse"})));
}

#[tokio::test]
async fn template_live_call_pins_the_captured_core_only_request_and_reply() {
    let v = captured();
    let (client, wire) = core_client(v["live"]["reply"].as_str().unwrap());
    let reply = client.instance_live().await.unwrap();
    assert_eq!(
        serde_json::to_value(reply).unwrap(),
        serde_json::from_str::<Value>(v["live"]["reply"].as_str().unwrap()).unwrap()
    );
    let sent = wire.sent.lock().unwrap();
    assert_eq!(sent[0]["method"], "flow.instance.live");
    assert_eq!(
        sent[0]["params"].to_string(),
        v["live"]["request"].as_str().unwrap()
    );
}

#[tokio::test]
async fn template_events_get_pins_captured_query_and_canonical_body_reply() {
    let v = captured();
    for event in v["events"].as_array().unwrap() {
        let (client, wire) = core_client(event["events_get_reply"].as_str().unwrap());
        let request: module_events::EventsGetRequest =
            serde_json::from_str(event["events_get_request"].as_str().unwrap()).unwrap();
        let reply = client.events_get(&request).await.unwrap();
        assert_eq!(
            reply,
            serde_json::from_str::<module_events::EventBody>(
                event["events_get_reply"].as_str().unwrap()
            )
            .unwrap()
        );
        let sent = wire.sent.lock().unwrap();
        assert_eq!(sent[0]["method"], "events_get");
        assert_eq!(
            sent[0]["params"].to_string(),
            event["events_get_request"].as_str().unwrap()
        );
    }
}

#[tokio::test]
async fn template_captured_reconciliation_applies_snapshot_then_ended_notice_and_ends_absent() {
    let (_dir, store) = fixture();
    store
        .flow_template_apply_event(InstanceEvent::Created, &record("absent", 1), 10)
        .unwrap();
    let held = body_record(&captured_event(0));
    store
        .flow_template_apply_event(InstanceEvent::Created, &held, 10)
        .unwrap();
    let event = captured_event(3);
    let fetcher = event_fetcher(Ok(reply_value(&event)));
    finish_reconciliation(&store, Ok(captured_live()), Vec::new(), 20).unwrap();
    assert_eq!(
        consume_notice(&store, &fetcher, &notice(&event), 1, 20).await,
        NoticeOutcome::Applied
    );
    let row = store
        .flow_template_instance(&held.flow_id)
        .unwrap()
        .unwrap();
    assert_eq!(row.state, "ended");
    // Event bodies carry no params; the ended instance keeps the params the
    // live snapshot bound, rather than losing them to the body's absence.
    let mut expected = body_record(&event);
    expected.params = Some(json!({"note": "watch Δ"}));
    assert_eq!(row.record, expected);
    assert_eq!(
        store
            .flow_template_instance("absent")
            .unwrap()
            .unwrap()
            .state,
        "ended"
    );
    assert_eq!(fetcher.calls.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn template_captured_expiry_body_queues_one_owner_notice_and_ended_queues_none() {
    let (dir, store) = fixture();
    let event = captured_event(2);
    let expected = body_record(&event);
    let conn = rusqlite::Connection::open(dir.join("store.sqlite")).unwrap();
    conn.execute("INSERT INTO agent(agent_id,name,tag,role,created_at_ms,updated_at_ms) VALUES(?1,'OWNER','t','assistant',1,1)",[&expected.agent_id]).unwrap();
    let fetcher = event_fetcher(Ok(reply_value(&event)));
    let expiry = notice(&event);
    assert_eq!(
        consume_notice(&store, &fetcher, &expiry, 1, expected.expires_at.unwrap()).await,
        NoticeOutcome::Applied
    );
    assert_eq!(
        consume_notice(
            &store,
            &fetcher,
            &expiry,
            2,
            expected.expires_at.unwrap() + 1
        )
        .await,
        NoticeOutcome::Dropped
    );
    assert_eq!(fetcher.calls.lock().unwrap().len(), 1);
    let expired = store
        .flow_template_instance(&expected.flow_id)
        .unwrap()
        .unwrap();
    assert_eq!(expired.state, "expired");
    assert_eq!(expired.record.params, expected.params);
    let ended = captured_event(3);
    let end_fetcher = event_fetcher(Ok(reply_value(&ended)));
    assert_eq!(
        consume_notice(
            &store,
            &end_fetcher,
            &notice(&ended),
            1,
            expected.expires_at.unwrap() + 2
        )
        .await,
        NoticeOutcome::Applied
    );
    let (count, text): (i64, String) = conn
        .query_row(
            "SELECT count(*), source_json FROM inbox_item WHERE family='flow_template_expiry'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(count, 1);
    assert!(text.contains("watch"));
}

#[test]
fn core_template_instance_ids_preserve_basal_canonical_vectors() {
    let (_dir, store) = fixture();
    let vectors: Value = serde_json::from_str(include_str!(
        "../../../../test-vectors/templates/instance-ids.json"
    ))
    .unwrap();
    for vector in vectors.as_array().unwrap() {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"basal-template-instance-v1\0");
        for value in [
            vector["template"].as_str().unwrap(),
            vector["agent_id"].as_str().unwrap(),
            vector["canonical_params"].as_str().unwrap(),
        ] {
            hasher.update(&(value.len() as u64).to_le_bytes());
            hasher.update(value.as_bytes());
        }
        let hash = hasher.finalize().to_hex().to_string();
        assert_eq!(hash, vector["hash"].as_str().unwrap());
        assert_eq!(
            format!("{}_{}", vector["template"].as_str().unwrap(), &hash[..16]),
            vector["flow_id"].as_str().unwrap()
        );
        let record = InstanceRecord {
            flow_id: vector["flow_id"].as_str().unwrap().into(),
            template: vector["template"].as_str().unwrap().into(),
            agent_id: vector["agent_id"].as_str().unwrap().into(),
            version: 1,
            expires_at: Some(2_000_000_000_000),
            seq: 1,
            params: Some(vector["params"].clone()),
            next_fire_at_ms: None,
            fire_is_due: false,
        };
        store
            .flow_template_apply_event(InstanceEvent::Created, &record, 20)
            .unwrap();
        assert_eq!(
            store
                .flow_template_instance(&record.flow_id)
                .unwrap()
                .unwrap()
                .record,
            record
        );
    }
    assert_eq!(vectors[5]["flow_id"], vectors[6]["flow_id"]);
    assert_ne!(vectors[1]["flow_id"], vectors[4]["flow_id"]);
}

/// How [`ScriptedCursor`] saw one delivery settled. An ack records the stored
/// sequence of the delivery's instance at that moment, which shows whether the
/// event was applied before it was acknowledged.
#[derive(Debug, PartialEq)]
enum Settled {
    Ack { stored_seq: Option<i64> },
    Nak(Duration),
    Term(String),
}

/// A cursor over a fixed list of deliveries from core's EVENT durable.
struct ScriptedCursor {
    store: Arc<AlfonsoCoreStore>,
    queued: std::collections::VecDeque<StreamDelivery>,
    in_flight: Option<StreamDelivery>,
    settled: Vec<Settled>,
}
impl ScriptedCursor {
    fn new(store: &Arc<AlfonsoCoreStore>, messages: Vec<Message>) -> Self {
        Self {
            store: Arc::clone(store),
            queued: messages
                .into_iter()
                .enumerate()
                .map(|(index, message)| StreamDelivery {
                    stream_seq: index as u64 + 1,
                    delivery_count: 1,
                    message,
                })
                .collect(),
            in_flight: None,
            settled: Vec::new(),
        }
    }
    fn settle(&mut self) -> StreamDelivery {
        self.in_flight
            .take()
            .expect("a settlement needs a delivery in flight")
    }
}
#[async_trait::async_trait]
impl StreamCursor for ScriptedCursor {
    async fn next(&mut self) -> cortexkit_bus_trait::BusResult<Option<StreamDelivery>> {
        assert!(
            self.in_flight.is_none(),
            "the previous delivery was never settled"
        );
        self.in_flight = self.queued.pop_front();
        Ok(self.in_flight.clone())
    }
    async fn ack(&mut self) -> cortexkit_bus_trait::BusResult<()> {
        let delivery = self.settle();
        let stored_seq = delivery
            .message
            .headers
            .get("flow_id")
            .and_then(|id| self.store.flow_template_instance(id).unwrap())
            .map(|row| row.record.seq);
        self.settled.push(Settled::Ack { stored_seq });
        Ok(())
    }
    async fn nak(&mut self, delay: Duration) -> cortexkit_bus_trait::BusResult<()> {
        self.settle();
        self.settled.push(Settled::Nak(delay));
        Ok(())
    }
    async fn term(&mut self, reason: Option<&str>) -> cortexkit_bus_trait::BusResult<()> {
        self.settle();
        self.settled
            .push(Settled::Term(reason.unwrap_or_default().to_owned()));
        Ok(())
    }
    async fn in_progress(&mut self) -> cortexkit_bus_trait::BusResult<()> {
        Ok(())
    }
}

/// Captures the fields of info and warning events logged while it is the thread's
/// default subscriber.
struct WarnLog(Arc<std::sync::Mutex<Vec<String>>>);
impl tracing::Subscriber for WarnLog {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        *metadata.level() <= tracing::Level::INFO
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        struct Fields(String);
        impl tracing::field::Visit for Fields {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                use std::fmt::Write;
                write!(self.0, " {}={value:?}", field.name()).unwrap();
            }
        }
        let mut fields = Fields(String::new());
        event.record(&mut fields);
        self.0.lock().unwrap().push(fields.0);
    }
}

/// Answers basal's core-only calls by method. A method without a reply never
/// answers, standing in for a basal that stopped responding; `stalled` is
/// woken each time such a call starts.
struct MethodWire {
    sent: std::sync::Mutex<Vec<Value>>,
    replies: std::collections::HashMap<&'static str, String>,
    stalled: tokio::sync::Notify,
}
impl crate::flow_relay::FlowRoute for MethodWire {
    fn call(
        &self,
        body: Vec<u8>,
    ) -> crate::BoxFuture<'_, Result<Vec<u8>, crate::flow_relay::FlowCallFailure>> {
        Box::pin(async move {
            let request: Value = serde_json::from_slice(&body).unwrap();
            let method = request["method"].as_str().unwrap().to_owned();
            self.sent.lock().unwrap().push(request);
            match self.replies.get(method.as_str()) {
                Some(reply) => Ok(format!("{{\"result\":{reply}}}").into_bytes()),
                None => {
                    self.stalled.notify_one();
                    std::future::pending().await
                }
            }
        })
    }
    fn close(&self) -> crate::BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}
struct MethodDialer(Arc<MethodWire>);
impl crate::basal_core_client::BasalCoreDialer for MethodDialer {
    fn open_core(
        &self,
    ) -> crate::BoxFuture<
        '_,
        Result<Arc<dyn crate::flow_relay::FlowRoute>, crate::route_open::RouteOpenFailure>,
    > {
        Box::pin(async move { Ok(self.0.clone() as Arc<dyn crate::flow_relay::FlowRoute>) })
    }
}
impl MethodWire {
    fn methods(&self) -> Vec<String> {
        self.sent
            .lock()
            .unwrap()
            .iter()
            .map(|sent| sent["method"].as_str().unwrap().to_owned())
            .collect()
    }
    fn calls(&self, method: &str) -> usize {
        self.methods().iter().filter(|m| *m == method).count()
    }
}

const EMPTY_LIVE: &str = r#"{"instances":[]}"#;

#[tokio::test]
async fn template_live_reader_logs_an_unreadable_flow_only_once() {
    let (_dir, store) = fixture();
    let store = Arc::new(store);
    let good = InstanceRecord {
        expires_at: None,
        ..record("readable", 1)
    };
    let reply = json!({"instances": [{"flow_id": "unreadable"}, good]}).to_string();
    let (tracker, wire) = tracker_with(&store, &[("flow.instance.live", &reply)], QUEUE_CAPACITY);
    let log = Arc::new(Mutex::new(Vec::new()));
    let _capture = tracing::subscriber::set_default(WarnLog(log.clone()));
    let mut reconcile_failed = false;
    tracker.reconcile(&mut reconcile_failed).await;
    tracker.reconcile(&mut reconcile_failed).await;
    assert!(!reconcile_failed);
    assert_eq!(wire.calls("flow.instance.live"), 2);
    assert!(store.flow_template_instance("readable").unwrap().is_some());
    assert_eq!(
        log.lock()
            .unwrap()
            .iter()
            .filter(|line| {
                line.contains("ignored an unreadable row")
                    && line.contains("flow_id=\"unreadable\"")
            })
            .count(),
        1
    );
}

fn tracker_with(
    store: &Arc<AlfonsoCoreStore>,
    replies: &[(&'static str, &str)],
    capacity: usize,
) -> (Arc<TemplateTracker>, Arc<MethodWire>) {
    let wire = Arc::new(MethodWire {
        sent: std::sync::Mutex::new(Vec::new()),
        replies: replies
            .iter()
            .map(|(method, reply)| (*method, (*reply).to_owned()))
            .collect(),
        stalled: tokio::sync::Notify::new(),
    });
    let client = BasalCoreClient::new(Arc::new(MethodDialer(wire.clone())));
    (
        TemplateTracker::with_queue_capacity(Arc::clone(store), Arc::new(client), capacity),
        wire,
    )
}

/// Runs the template task until dropped.
struct TemplateTask(tokio::task::JoinHandle<Result<(), String>>);
impl Drop for TemplateTask {
    fn drop(&mut self) {
        self.0.abort();
    }
}
fn spawn_template_task(tracker: &Arc<TemplateTracker>) -> TemplateTask {
    let tracker = Arc::clone(tracker);
    TemplateTask(tokio::spawn(async move { tracker.run().await }))
}

async fn wait_until(limit: Duration, mut ready: impl FnMut() -> bool) {
    tokio::time::timeout(limit, async {
        while !ready() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the condition held in time");
}

async fn consume(
    cursor: &mut ScriptedCursor,
    hub: &crate::bus::broca_run_events::BrocaRunEvents,
    tracker: &TemplateTracker,
) -> bool {
    crate::bus::broca_run_events::consume_routed(
        &mut crate::bus::event_cursor::MetadataCursor(cursor),
        hub,
        Some(tracker),
        None,
        &account(),
    )
    .await
    .unwrap()
}

/// A Broca run event as Broca publishes it, in the captured notices' account.
fn broca_started() -> Message {
    let subject = account().event_subject("broca", "run.started", 1).unwrap();
    let (epoch, run_id) = ("lineage-1", "run-1");
    Message {
        id: crate::bus::broca_run_events::event_key(epoch, run_id, 1, &subject, None),
        digest: cortexkit_bus_trait::ContentDigest::of_bytes(b"{}"),
        headers: cortexkit_bus_trait::Headers::from([
            ("kind".into(), "run.started".into()),
            ("run_id".into(), run_id.into()),
            (
                "session_ref".into(),
                "0123456789abcdef0123456789abcdef".into(),
            ),
            ("epoch".into(), epoch.into()),
            ("seq".into(), "1".into()),
        ]),
        subject,
    }
}

#[tokio::test]
async fn template_reader_subjects_queue_only_broadcasts_or_core_deliveries() {
    for (reader, queued) in [
        (None, true),
        (Some(prefrontal_core::MODULE_ID), true),
        (Some("broca"), false),
    ] {
        let (_dir, store) = fixture();
        let store = Arc::new(store);
        let event = captured_event(0);
        let (tracker, _) = tracker_with(&store, &[], QUEUE_CAPACITY);
        let hub = crate::bus::broca_run_events::BrocaRunEvents::default();
        let mut message = notice_message(&event);
        if let Some(reader) = reader {
            message.subject = account()
                .event_subject_with_reader("basal", "flow_instance_created", 1, reader)
                .unwrap();
        }
        let mut cursor = ScriptedCursor::new(&store, vec![message]);
        assert!(consume(&mut cursor, &hub, &tracker).await);
        assert_eq!(
            cursor.settled,
            [Settled::Ack { stored_seq: None }],
            "{reader:?}"
        );
        let notice = tracker.queued.lock().await.try_recv().ok();
        assert_eq!(notice.is_some(), queued, "{reader:?}");
        if let Some(notice) = notice {
            assert_eq!(notice.event, InstanceEvent::Created);
        }
        assert_eq!(hub.health()["refused"], 0, "{reader:?}");
        assert_eq!(hub.health()["ignored"], usize::from(!queued), "{reader:?}");
    }
}

/// A Basal lifecycle event read from core's EVENT durable is routed to the
/// template tracker, acknowledged once queued, and applied by the template
/// task without any snapshot beyond the one the task starts with.
#[tokio::test]
async fn template_event_from_core_event_durable_is_applied_by_the_template_task_without_reconcile()
{
    let (_dir, store) = fixture();
    let store = Arc::new(store);
    let event = captured_event(0);
    let expected = body_record(&event);
    let (tracker, wire) = tracker_with(
        &store,
        &[
            ("flow.instance.live", EMPTY_LIVE),
            ("events_get", event["events_get_reply"].as_str().unwrap()),
        ],
        QUEUE_CAPACITY,
    );
    let hub = crate::bus::broca_run_events::BrocaRunEvents::default();
    let mut cursor = ScriptedCursor::new(&store, vec![notice_message(&event)]);
    assert!(consume(&mut cursor, &hub, &tracker).await);
    // Acknowledged once queued, before the template task applies it.
    assert_eq!(cursor.settled, [Settled::Ack { stored_seq: None }]);
    let _task = spawn_template_task(&tracker);
    wait_until(Duration::from_secs(5), || {
        store
            .flow_template_instance(&expected.flow_id)
            .unwrap()
            .is_some()
    })
    .await;
    // The captured deadline lies in the past, so the watch is also expired on
    // the real clock; the record itself is the event's body.
    assert_eq!(
        store
            .flow_template_instance(&expected.flow_id)
            .unwrap()
            .unwrap()
            .record,
        expected
    );
    assert_eq!(
        wire.methods(),
        ["flow.instance.live", "events_get"],
        "only the task's starting snapshot was requested"
    );
    let health = hub.health();
    assert_eq!(health["refused"], 0, "not handled as a Broca run event");
    assert_eq!(health["applied"], 0);
}

/// The template task is stuck fetching a Basal body, and a Broca run event
/// arrives right behind that Basal notice: the durable's consumer loop
/// settles both at once, so the Broca event reaches its waiters undelayed.
#[tokio::test]
async fn template_stalled_basal_fetch_does_not_delay_the_broca_event_after_it() {
    let (_dir, store) = fixture();
    let store = Arc::new(store);
    let event = captured_event(0);
    // No events_get reply: the body fetch never answers.
    let (tracker, wire) = tracker_with(
        &store,
        &[("flow.instance.live", EMPTY_LIVE)],
        QUEUE_CAPACITY,
    );
    let hub = crate::bus::broca_run_events::BrocaRunEvents::default();
    let _task = spawn_template_task(&tracker);
    let mut cursor = ScriptedCursor::new(&store, vec![notice_message(&event), broca_started()]);
    let settle_one = Duration::from_millis(500);
    assert!(
        tokio::time::timeout(settle_one, consume(&mut cursor, &hub, &tracker))
            .await
            .expect("the Basal notice is settled without waiting on basal")
    );
    tokio::time::timeout(Duration::from_secs(5), wire.stalled.notified())
        .await
        .expect("the template task is now stuck in the body fetch");
    assert!(
        tokio::time::timeout(settle_one, consume(&mut cursor, &hub, &tracker))
            .await
            .expect("the Broca event behind the stalled fetch is not delayed")
    );
    assert_eq!(
        hub.health()["applied"],
        1,
        "the Broca run event was recorded"
    );
    assert_eq!(
        cursor.settled,
        [
            Settled::Ack { stored_seq: None },
            Settled::Ack { stored_seq: None }
        ]
    );
    assert_eq!(
        wire.calls("events_get"),
        1,
        "the fetch is still in progress"
    );
}

/// A lifecycle notice whose identity headers are malformed can never become
/// valid, so it is acknowledged with a logged reason instead of redelivered.
#[tokio::test]
async fn template_malformed_event_from_core_event_durable_is_acked_and_logged() {
    let (_dir, store) = fixture();
    let store = Arc::new(store);
    let event = captured_event(0);
    let (tracker, wire) = tracker_with(
        &store,
        &[("events_get", event["events_get_reply"].as_str().unwrap())],
        QUEUE_CAPACITY,
    );
    let hub = crate::bus::broca_run_events::BrocaRunEvents::default();
    let mut message = notice_message(&event);
    message.id = "watch_465daedef0472710:99".into();
    let mut cursor = ScriptedCursor::new(&store, vec![message]);
    let log = Arc::new(std::sync::Mutex::new(Vec::new()));
    let _capture = tracing::subscriber::set_default(WarnLog(log.clone()));
    assert!(consume(&mut cursor, &hub, &tracker).await);
    assert_eq!(cursor.settled, [Settled::Ack { stored_seq: None }]);
    assert!(wire.methods().is_empty(), "no body was fetched");
    assert!(
        tracker.queued.lock().await.try_recv().is_err(),
        "nothing was queued for the template task"
    );
    let log = log.lock().unwrap();
    assert_eq!(log.len(), 1, "{log:?}");
    assert!(
        log[0].contains("flow.template.notice_invalid"),
        "{}",
        log[0]
    );
    assert!(
        log[0].contains("message id does not match flow_id:seq"),
        "{}",
        log[0]
    );
    assert_eq!(
        hub.health()["refused"],
        0,
        "not handled as a Broca run event"
    );
}

/// The template task retries a body it cannot verify with a backoff, and
/// once the budget is spent it gives the notice up and reconciles from
/// basal's snapshot at once instead of waiting for the 60-second tick.
#[tokio::test(start_paused = true)]
async fn template_unfetchable_body_is_retried_then_replaced_by_an_early_reconcile() {
    let (_dir, store) = fixture();
    let store = Arc::new(store);
    let event = captured_event(0);
    let mut reply = reply_value(&event);
    reply["digest"] = json!("0".repeat(64));
    let reply = reply.to_string();
    let (tracker, wire) = tracker_with(
        &store,
        &[("flow.instance.live", EMPTY_LIVE), ("events_get", &reply)],
        QUEUE_CAPACITY,
    );
    let hub = crate::bus::broca_run_events::BrocaRunEvents::default();
    let _task = spawn_template_task(&tracker);
    wait_until(Duration::from_secs(5), || {
        wire.calls("flow.instance.live") == 1
    })
    .await;
    let started = tokio::time::Instant::now();
    let mut cursor = ScriptedCursor::new(&store, vec![notice_message(&event)]);
    assert!(consume(&mut cursor, &hub, &tracker).await);
    wait_until(Duration::from_secs(120), || {
        wire.calls("flow.instance.live") == 2
    })
    .await;
    assert!(
        started.elapsed() < Duration::from_secs(60),
        "the reconcile came early, not from the 60-second tick: {:?}",
        started.elapsed()
    );
    assert_eq!(
        wire.calls("events_get") as u64,
        module_events::FETCH_ATTEMPT_LIMIT,
        "the body was tried exactly the budget's number of times"
    );
    assert!(store
        .flow_template_instance(&body_record(&event).flow_id)
        .unwrap()
        .is_none());
}

#[tokio::test(start_paused = true)]
async fn template_reconcile_store_failure_keeps_event_consumer_up_and_retries_on_tick() {
    let (dir, store) = fixture();
    let store = Arc::new(store);
    let conn = rusqlite::Connection::open(dir.join("store.sqlite")).unwrap();
    conn.execute_batch(
        "CREATE TRIGGER fail_template_reconcile BEFORE INSERT ON flow_template_instance
         BEGIN SELECT RAISE(ABORT, 'template store unavailable'); END;",
    )
    .unwrap();
    let mut expected = record("retry-flow", 1);
    expected.expires_at = Some(i64::MAX);
    let snapshot = json!({"instances": [&expected]}).to_string();
    let (tracker, wire) =
        tracker_with(&store, &[("flow.instance.live", &snapshot)], QUEUE_CAPACITY);
    let log = Arc::new(std::sync::Mutex::new(Vec::new()));
    let _capture = tracing::subscriber::set_default(WarnLog(log.clone()));
    let task = spawn_template_task(&tracker);
    let failed_warnings = || {
        log.lock()
            .unwrap()
            .iter()
            .filter(|line| line.contains("template store unavailable"))
            .count()
    };
    wait_until(Duration::from_secs(5), || {
        task.0.is_finished() || failed_warnings() > 0
    })
    .await;
    // The connected serve loop tears down its consumers if this task finishes.
    assert!(
        !task.0.is_finished(),
        "the store failure stopped the tracker"
    );
    let hub = crate::bus::broca_run_events::BrocaRunEvents::default();
    let mut cursor = ScriptedCursor::new(&store, vec![broca_started()]);
    assert!(consume(&mut cursor, &hub, &tracker).await);
    assert_eq!(cursor.settled, [Settled::Ack { stored_seq: None }]);
    assert_eq!(hub.health()["applied"], 1);

    tokio::time::advance(RECONCILE_INTERVAL).await;
    wait_until(Duration::from_secs(5), || {
        wire.calls("flow.instance.live") == 2
    })
    .await;
    assert_eq!(failed_warnings(), 1, "one warning for both failed attempts");
    assert!(store
        .flow_template_instance(&expected.flow_id)
        .unwrap()
        .is_none());

    conn.execute_batch("DROP TRIGGER fail_template_reconcile;")
        .unwrap();
    tokio::time::advance(RECONCILE_INTERVAL).await;
    wait_until(Duration::from_secs(5), || {
        store
            .flow_template_instance(&expected.flow_id)
            .unwrap()
            .is_some()
    })
    .await;
    assert!(!task.0.is_finished());
    assert_eq!(wire.calls("flow.instance.live"), 3);
    assert_eq!(
        store
            .flow_template_instance(&expected.flow_id)
            .unwrap()
            .unwrap()
            .record,
        expected
    );
}

/// While the template task is behind and its queue is full, a lifecycle
/// notice gets a short redelivery delay, then stops occupying a slot if the
/// queue stays full. Warnings are limited even as the queue drains and refills.
#[tokio::test]
async fn template_full_queue_bounds_redelivery_and_rate_limits_warnings() {
    let (_dir, store) = fixture();
    let store = Arc::new(store);
    let (tracker, _wire) = tracker_with(&store, &[], 1);
    let hub = crate::bus::broca_run_events::BrocaRunEvents::default();
    let log = Arc::new(std::sync::Mutex::new(Vec::new()));
    let _capture = tracing::subscriber::set_default(WarnLog(log.clone()));
    let mut cursor = ScriptedCursor::new(
        &store,
        (0..4)
            .map(|index| notice_message(&captured_event(index)))
            .collect(),
    );
    for _ in 0..3 {
        assert!(consume(&mut cursor, &hub, &tracker).await);
    }
    // Stand in for the template task taking the one queued notice.
    assert!(tracker.queued.lock().await.try_recv().is_ok());
    assert!(consume(&mut cursor, &hub, &tracker).await);
    let mut again = ScriptedCursor::new(&store, vec![notice_message(&captured_event(1))]);
    assert!(consume(&mut again, &hub, &tracker).await);
    let mut exhausted = ScriptedCursor::new(&store, vec![notice_message(&captured_event(1))]);
    exhausted.queued[0].delivery_count = 3;
    assert!(consume(&mut exhausted, &hub, &tracker).await);
    assert_eq!(
        cursor.settled,
        [
            Settled::Ack { stored_seq: None },
            Settled::Nak(QUEUE_FULL_RETRY),
            Settled::Nak(QUEUE_FULL_RETRY),
            Settled::Ack { stored_seq: None },
        ]
    );
    assert_eq!(again.settled, [Settled::Nak(QUEUE_FULL_RETRY)]);
    assert_eq!(
        exhausted.settled,
        [Settled::Term("event_retry_limit".into())]
    );
    let log = log.lock().unwrap();
    let full = log
        .iter()
        .filter(|line| line.contains("template notice queue unavailable"))
        .count();
    assert_eq!(full, 2, "one warning each for nak and termination: {log:?}");
}

/// A snapshot request that basal never answers is given up after
/// SNAPSHOT_TIMEOUT and handled like an unserved snapshot: the warning is
/// logged once, and the template task goes on to apply the notice queued
/// behind it.
#[tokio::test(start_paused = true)]
async fn template_snapshot_that_never_answers_times_out_and_queued_notice_applies() {
    let (_dir, store) = fixture();
    let store = Arc::new(store);
    let event = captured_event(0);
    let expected = body_record(&event);
    // No flow.instance.live reply: the snapshot request never answers.
    let (tracker, wire) = tracker_with(
        &store,
        &[("events_get", event["events_get_reply"].as_str().unwrap())],
        QUEUE_CAPACITY,
    );
    let hub = crate::bus::broca_run_events::BrocaRunEvents::default();
    let log = Arc::new(std::sync::Mutex::new(Vec::new()));
    let _capture = tracing::subscriber::set_default(WarnLog(log.clone()));
    let started = tokio::time::Instant::now();
    let _task = spawn_template_task(&tracker);
    let mut cursor = ScriptedCursor::new(&store, vec![notice_message(&event)]);
    assert!(consume(&mut cursor, &hub, &tracker).await);
    wait_until(Duration::from_secs(55), || {
        store
            .flow_template_instance(&expected.flow_id)
            .unwrap()
            .is_some()
    })
    .await;
    assert!(
        started.elapsed() >= SNAPSHOT_TIMEOUT,
        "the notice waited for the snapshot to time out: {:?}",
        started.elapsed()
    );
    assert_eq!(
        store
            .flow_template_instance(&expected.flow_id)
            .unwrap()
            .unwrap()
            .record,
        expected
    );
    assert_eq!(wire.methods(), ["flow.instance.live", "events_get"]);
    let log = log.lock().unwrap();
    let unavailable = log
        .iter()
        .filter(|line| line.contains("flow.instance.live unavailable"))
        .collect::<Vec<_>>();
    assert_eq!(unavailable.len(), 1, "{log:?}");
    assert!(
        unavailable[0].contains("did not answer within 30s"),
        "{log:?}"
    );
}

/// Basal's lifecycle subjects are read only through core's EVENT durable: the
/// bus refuses core a plain subscription to them, so no runtime crate may
/// open one.
#[test]
fn core_opens_no_plain_bus_subscription() {
    fn sources(dir: &std::path::Path, found: &mut Vec<std::path::PathBuf>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                sources(&path, found);
            } else if path.extension().is_some_and(|ext| ext == "rs") {
                found.push(path);
            }
        }
    }
    let mut files = Vec::new();
    let crates = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap();
    for package in [
        "prefrontal-ground",
        "prefrontal-base",
        "prefrontal-campaign",
        "prefrontal-core-module",
    ] {
        sources(&crates.join(package).join("src"), &mut files);
    }
    assert!(files.len() > 10, "the runtime crates' sources were found");
    // Built at run time so this test's own source does not match.
    let needles = [
        format!("client.{}(", "subscribe"),
        format!("client().{}(", "subscribe"),
    ];
    let mut offenders = Vec::new();
    for file in files {
        let text = std::fs::read_to_string(&file).unwrap();
        for (number, line) in text.lines().enumerate() {
            if needles.iter().any(|needle| line.contains(needle.as_str())) {
                offenders.push(format!(
                    "{}:{}: {}",
                    file.display(),
                    number + 1,
                    line.trim()
                ));
            }
        }
    }
    assert!(offenders.is_empty(), "{offenders:#?}");
    for event in EVENTS {
        assert!(lifecycle_event(
            &account().event_subject("basal", event.name(), 1).unwrap(),
            &account()
        )
        .is_some());
    }
}

struct RefusingFlowDialer(std::sync::atomic::AtomicUsize, &'static [&'static str]);
impl crate::basal_core_client::BasalCoreDialer for RefusingFlowDialer {
    fn open_core(
        &self,
    ) -> crate::BoxFuture<
        '_,
        Result<Arc<dyn crate::flow_relay::FlowRoute>, crate::route_open::RouteOpenFailure>,
    > {
        Box::pin(async move {
            let call = self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Err(crate::route_open::RouteOpenFailure::Refused {
                code: self.1[call % self.1.len()].into(),
                message: "refused".into(),
                detail: None,
            })
        })
    }
}

#[tokio::test]
async fn flow_template_read_logs_each_distinct_refusal_once() {
    let (_dir, store) = fixture();
    let dialer = Arc::new(RefusingFlowDialer(
        Default::default(),
        &["not_permitted", "unavailable"],
    ));
    let tracker = TemplateTracker::new(Arc::new(store), Arc::new(BasalCoreClient::new(dialer)));
    let log = Arc::new(std::sync::Mutex::new(Vec::new()));
    let _capture = tracing::subscriber::set_default(WarnLog(log.clone()));
    for _ in 0..4 {
        assert!(tracker.template_choices().await.is_err());
    }
    let log = log.lock().unwrap();
    let warnings: Vec<_> = log
        .iter()
        .filter(|line| line.contains("flow.templates unavailable"))
        .collect();
    assert_eq!(warnings.len(), 2);
    assert!(warnings[0].contains("not_permitted"));
    assert!(warnings[1].contains("code: \"unavailable\""));
}

#[tokio::test(start_paused = true)]
async fn template_catalog_absence_waits_for_provider_and_refusal_still_retries() {
    use std::sync::atomic::Ordering;
    let (_dir, store) = fixture();
    let store = Arc::new(store);
    let record = body_record(&captured_event(0));
    store
        .flow_template_apply_event(InstanceEvent::Created, &record, 0)
        .unwrap();
    let state = Arc::new(crate::flow_presence::TestState {
        modules: std::sync::Mutex::new(Ok(vec![])),
        changes: tokio::sync::watch::channel(0).0,
    });
    let presence = crate::flow_presence::FlowPresence::for_test(state.clone());
    let dialer = Arc::new(RefusingFlowDialer(Default::default(), &["unavailable"]));
    let client = Arc::new(BasalCoreClient::new(dialer.clone()));
    let tracker = TemplateTracker::new(store.clone(), client).with_presence(presence.clone());
    let log = Arc::new(std::sync::Mutex::new(Vec::new()));
    let _capture = tracing::subscriber::set_default(WarnLog(log.clone()));
    let _task = spawn_template_task(&tracker);
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_secs(180)).await;
    tokio::task::yield_now().await;
    assert_eq!(dialer.0.load(Ordering::SeqCst), 0);
    assert_eq!(
        store
            .flow_template_instance(&record.flow_id)
            .unwrap()
            .unwrap()
            .record,
        record
    );
    assert!(presence.check().await.absent);
    assert_eq!(
        log.lock()
            .unwrap()
            .iter()
            .filter(|line| line.contains("no module in the daemon catalog serves flows"))
            .count(),
        1
    );
    *state.modules.lock().unwrap() = Ok(vec![
        json!({"module_id":"replacement", "roles":[{"role":"management_surface", "operations":[{"name":"flow.instance.live"}]}]}),
    ]);
    state.changes.send_modify(|n| *n += 1);
    wait_until(Duration::from_secs(5), || {
        dialer.0.load(Ordering::SeqCst) >= 1
    })
    .await;
    tokio::time::advance(Duration::from_secs(60)).await;
    wait_until(Duration::from_secs(5), || {
        dialer.0.load(Ordering::SeqCst) >= 2
    })
    .await;
    assert_eq!(
        store
            .flow_template_instance(&record.flow_id)
            .unwrap()
            .unwrap()
            .record,
        record
    );
}

#[tokio::test]
async fn template_catalog_errors_are_unknown_and_non_management_roles_do_not_count() {
    let state = Arc::new(crate::flow_presence::TestState {
        modules: std::sync::Mutex::new(Err(())),
        changes: tokio::sync::watch::channel(0).0,
    });
    let presence = crate::flow_presence::FlowPresence::for_test(state.clone());
    assert!(
        !presence.check().await.absent,
        "catalog errors retain retry behavior"
    );
    *state.modules.lock().unwrap() = Ok(vec![
        json!({"module_id":"basal", "roles":[{"role":"internal_service", "operations":[{"name":"flow.instance.live"}]}]}),
    ]);
    assert!(presence.check().await.absent);
}

#[tokio::test(start_paused = true)]
async fn template_catalog_reconciles_on_provider_changes_not_unrelated_changes() {
    let (_dir, store) = fixture();
    let state = Arc::new(crate::flow_presence::TestState {
        modules: std::sync::Mutex::new(Ok(vec![])),
        changes: tokio::sync::watch::channel(0).0,
    });
    let (tracker, wire) = tracker_with(
        &Arc::new(store),
        &[("flow.instance.live", EMPTY_LIVE)],
        QUEUE_CAPACITY,
    );
    let tracker =
        tracker.with_presence(crate::flow_presence::FlowPresence::for_test(state.clone()));
    let _task = spawn_template_task(&tracker);
    tokio::task::yield_now().await;
    let basal = |spawn| {
        json!({
            "module_id":"basal", "spawn":spawn, "roles":[{
                "role":"management_surface", "operations":[{"name":"flow.instance.live"}]
            }]
        })
    };
    let unrelated = json!({"module_id":"unrelated"});
    let publish = |modules| {
        *state.modules.lock().unwrap() = Ok(modules);
        state.changes.send_modify(|n| *n += 1);
    };
    let calls = || wire.calls("flow.instance.live");
    publish(vec![basal(1)]);
    wait_until(Duration::from_secs(5), || calls() == 1).await;

    publish(vec![unrelated.clone(), basal(1)]);
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(
        calls(),
        1,
        "unrelated registration must not request a snapshot"
    );

    publish(vec![basal(2), unrelated]);
    wait_until(Duration::from_secs(5), || calls() == 2).await;
    tokio::time::advance(RECONCILE_INTERVAL).await;
    wait_until(Duration::from_secs(5), || calls() == 3).await;
}

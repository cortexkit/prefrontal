use crate::bus::{
    broca_run_events::{consume_routed, BrocaRunEvents},
    event_readers::{EventCursor, ReadFailure, Readers, FLOW_OWNER_CARDS},
};
use crate::inbox::{
    family_a::CoreTemplates,
    render::{assemble_delivery, render_body, PreparedItem, RenderMode},
};
use cortexkit_bus_naming::AccountNames;
use cortexkit_bus_trait::{
    BusResult, ContentDigest, Headers, Message, StreamCursor, StreamDelivery,
};
use prefrontal_core_store::{
    bus_outbox::canonical_body_bytes,
    dev_descriptor,
    inbox::{InboxItem, InboxTarget},
    open_migrated_for_tests, AlfonsoCoreStore, ScratchDir,
};
use serde_json::{json, Value};
use std::{sync::Arc, time::Duration};

const CARDS_AGENT: &str = "agent_0123456789abcdef";
const HEALTH_AGENT: &str = "agent-example";
const HEALTH_EVENT: &str = "flow_owner_notice";
const FOOTER: &str = r#"flow(action="list") shows all of them with the details."#;

struct Fixture {
    store: Arc<AlfonsoCoreStore>,
    conn: rusqlite::Connection,
    dir: ScratchDir,
}

impl Fixture {
    fn new() -> Self {
        let dir = ScratchDir::new("flow-owner-cards");
        let path = dir.join("store.db");
        let store =
            open_migrated_for_tests(&dev_descriptor("flow-owner-cards", path.to_string_lossy()))
                .unwrap();
        let conn = rusqlite::Connection::open(path).unwrap();
        conn.execute("INSERT OR IGNORE INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES('cards_local','local','local')", []).unwrap();
        Self {
            store: Arc::new(store),
            conn,
            dir,
        }
    }

    fn add_agent(&self, agent: &str) {
        self.conn.execute(
            "INSERT INTO agent(agent_id,name,tag,role,created_at_ms,updated_at_ms) VALUES(?1,'FONSO','fonso','assistant',1,1)", [agent],
        ).unwrap();
        self.conn
            .execute(
                "UPDATE agent SET residence_harness='opencode',
             residence_address_json='{\"server\":\"fixture\",\"session\":\"head\",\"version\":1}',
             residence_machine_id='cards_local',residence_epoch=1,residence_state='live'
             WHERE agent_id=?1",
                [agent],
            )
            .unwrap();
    }

    fn readers(&self) -> Readers {
        Readers {
            handler: Arc::new(crate::manager_runtime::ManagerRuntime::new_for_tests(
                self.store.clone(),
                self.dir.join("connection.json"),
                self.dir.join("store.db"),
                self.dir.to_path_buf(),
            )),
            cadence: Arc::default(),
        }
    }

    fn pending(&self, agent: &str) -> Vec<InboxItem> {
        self.store
            .inbox_pending_items(&InboxTarget::Head(agent.into()))
            .unwrap()
    }

    fn reopen(self) -> Self {
        let Self { store, conn, dir } = self;
        drop(store);
        let store = Arc::new(
            open_migrated_for_tests(&dev_descriptor(
                "flow-owner-cards",
                dir.join("store.db").to_string_lossy(),
            ))
            .unwrap(),
        );
        Self { store, conn, dir }
    }
}

struct One<'a> {
    delivery: Option<StreamDelivery>,
    body: &'a [u8],
    settled: Option<&'static str>,
}

#[async_trait::async_trait]
impl StreamCursor for One<'_> {
    async fn next(&mut self) -> BusResult<Option<StreamDelivery>> {
        Ok(self.delivery.take())
    }
    async fn ack(&mut self) -> BusResult<()> {
        assert!(self.settled.replace("ack").is_none());
        Ok(())
    }
    async fn nak(&mut self, _: Duration) -> BusResult<()> {
        assert!(self.settled.replace("nak").is_none());
        Ok(())
    }
    async fn term(&mut self, _: Option<&str>) -> BusResult<()> {
        assert!(self.settled.replace("term").is_none());
        Ok(())
    }
    async fn in_progress(&mut self) -> BusResult<()> {
        unreachable!()
    }
}

impl EventCursor for One<'_> {
    fn payload(&self) -> Option<&[u8]> {
        Some(self.body)
    }
}

async fn deliver(readers: &Readers, module: &str, event: &str, body: &[u8]) -> &'static str {
    let account = AccountNames::derive("owner_cards_test").unwrap();
    let subject = account.event_subject(module, event, 1).unwrap();
    if module == "basal" {
        assert!(crate::bus::event_cursor::core_event_filter(&account)
            .unwrap()
            .accepts(&subject));
    }
    let digest = ContentDigest::of_bytes(body);
    let request: Value = serde_json::from_slice(body).unwrap();
    let mut cursor = One {
        delivery: Some(StreamDelivery {
            stream_seq: 1,
            delivery_count: 1,
            message: Message {
                subject,
                id: request["notice_id"].as_str().unwrap().into(),
                digest,
                headers: Headers::from([("Ck-Content-Digest".into(), digest.to_string())]),
            },
        }),
        body,
        settled: None,
    };
    assert!(consume_routed(
        &mut cursor,
        &BrocaRunEvents::default(),
        None,
        Some(readers),
        &account
    )
    .await
    .unwrap());
    cursor.settled.unwrap()
}

fn waiting(flows: Value) -> Value {
    json!({
        "notice_id": "agent_0123456789abcdef:some-move:waiting_after_move", "agent_id": CARDS_AGENT,
        "kind": "waiting_after_move", "at_ms": 1000, "flows": flows, "more": 0,
    })
}

fn assert_notice(item: &InboxItem, expected: &str) {
    let templates = CoreTemplates::without_store();
    assert_eq!(item.family, "flow_owner_notice");
    assert_eq!(
        render_body(item, None, RenderMode::Idle, &templates).unwrap(),
        expected
    );
    let prepared = PreparedItem::prepare(item, None, RenderMode::Idle, &templates, None).unwrap();
    let digest = String::from_utf8(assemble_delivery(
        &[&prepared],
        RenderMode::Idle,
        &templates,
        None,
        None,
    ))
    .unwrap();
    assert!(
        digest.contains(&format!("## Automations\n{expected}")),
        "{digest}"
    );
}

#[tokio::test]
async fn flow_owner_cards_producer_samples_reach_the_owner_through_the_bus_reader() {
    let three = format!("After your move to this computer, 3 of your automations can't run yet:\n\
        - /work/site/build.log contains “READY”: its package @cortexkit/flow-watch-file isn't installed here; ask the user to install it from the Catalog, and the automation starts by itself.\n\
        - Deploy notes: its approval card has no answer yet; the user finds it under Approvals.\n\
        - Disk watch: it can't be installed on this computer.\n{FOOTER}");
    let mut twenty_two =
        "After your move to this computer, 22 of your automations can't run yet:\n".to_owned();
    for i in 0..20 {
        twenty_two.push_str(&format!("- flow-{i:02}: its approval card ended without an answer; install the automation again to ask the user once more.\n"));
    }
    twenty_two.push_str(&format!("- and 2 more.\n{FOOTER}"));
    macro_rules! sample {
        ($name:literal) => {
            include_bytes!(concat!(
                "../../../../../test-vectors/flow-owner-cards-v1/",
                $name
            ))
            .as_slice()
        };
    }
    for (event, agent, body, expected) in [
        (FLOW_OWNER_CARDS, CARDS_AGENT, sample!("waiting-after-move.json"), three.as_str()),
        (FLOW_OWNER_CARDS, CARDS_AGENT, sample!("waiting-after-move-more.json"), twenty_two.as_str()),
        (HEALTH_EVENT, HEALTH_AGENT, sample!("failing-repeats.json"), "flow-example v2 has failed 3 runs in a row since 1970-01-01T00:00:01.000Z: script. It runs again by itself."),
        (HEALTH_EVENT, HEALTH_AGENT, sample!("failing-used-up.json"), "flow-example v2 failed at 1970-01-01T00:00:03.000Z: script. It doesn't run again by itself, so what it was meant to do hasn't happened. Do that now, or set the automation up again."),
        (HEALTH_EVENT, HEALTH_AGENT, sample!("failing-refused-call.json"), "flow-example v2 has failed 3 runs in a row since 1970-01-01T00:00:01.000Z: script:plexus.sign_in_needed. It runs again by itself."),
        (FLOW_OWNER_CARDS, CARDS_AGENT, sample!("approved.json"), "The user approved your automation \"Deploy notes\"; it runs now."),
        (FLOW_OWNER_CARDS, CARDS_AGENT, sample!("declined.json"), "The user declined your automation \"Deploy notes\". It stays off; if they want it after all, install a new version of it."),
        (FLOW_OWNER_CARDS, CARDS_AGENT, sample!("card-ended.json"), "The approval card of your automation \"Deploy notes\" ended without an answer. Install it again to ask the user once more."),
    ] {
        let fixture = Fixture::new();
        fixture.add_agent(agent);
        assert_eq!(deliver(&fixture.readers(), "basal", event, body).await, "ack");
        let items = fixture.pending(agent);
        assert_eq!(items.len(), 1);
        let item = &items[0];
        assert_notice(item, expected);
        if event == FLOW_OWNER_CARDS {
            assert!(item.source.get("flow_id").is_none());
            assert!(item.source.get("flow_version").is_none());
            assert!(item.notice.replace_key.is_none());
            // The answer to a card rides along with the agent's next wake.
            let wakes = expected.starts_with("After your move");
            assert_eq!(item.notice.attention == cortexkit_role_agent_inbox::post::Attention::Wake, wakes);
            if wakes {
                assert_eq!(item.source["wake_policy"], json!({"source_kind": "flow", "source_key": "flow_owner_notice"}));
            }
        }
    }
}

#[tokio::test]
async fn flow_owner_cards_renders_all_reasons_and_tolerates_added_fields() {
    let fixture = Fixture::new();
    fixture.add_agent(CARDS_AGENT);
    let readers = fixture.readers();
    let cases = [
        ("waits_for_card", "its approval card has no answer yet; the user finds it under Approvals", None),
        ("waits_for_key", "a key that it needs isn't confirmed yet; it starts by itself once the key is there", None),
        ("key_missing", "a key that it needs wasn't granted; add the key, then install a new version of the automation", None),
        ("declined", "the user declined its approval card; if they want it after all, install a new version of it", None),
        ("card_ended", "its approval card ended without an answer; install the automation again to ask the user once more", None),
        ("not_ready", "Automations couldn't check it yet; it tries again by itself", None),
        ("cant_run_here", "it can't be installed on this computer", None),
        ("settings_dont_fit", "its settings don't fit on this computer", None),
        ("other_code", "its package has other code under the same version here; ask the user to update that package in the Catalog", Some("its package Cat ‹'' has other code under the same version here; ask the user to update that package in the Catalog")),
        ("package_missing", "its package isn't installed here; ask the user to install it from the Catalog, and the automation starts by itself", Some("its package Cat ‹'' isn't installed here; ask the user to install it from the Catalog, and the automation starts by itself")),
        ("not_yet_documented", "it waits for something that this message can't name", None),
    ];
    for (i, (reason, plain, named)) in cases.into_iter().enumerate() {
        for with_package in [false, true] {
            let mut entry = json!({"flow_id": "some-flow", "title": format!("<\n{}", "界".repeat(80)), "reason": reason, "added_later": {"x": true}});
            if with_package {
                entry["package"] = json!("Cat\n<`\"");
            }
            let mut request = waiting(json!([entry]));
            request["added_later"] = json!(1);
            let id = format!("{CARDS_AGENT}:move-{i}-{with_package}:waiting_after_move");
            request["notice_id"] = json!(id);
            assert_eq!(
                deliver(
                    &readers,
                    "basal",
                    FLOW_OWNER_CARDS,
                    &canonical_body_bytes(&request).unwrap()
                )
                .await,
                "ack"
            );
            let item = fixture
                .pending(CARDS_AGENT)
                .into_iter()
                .find(|item| item.source["notice_id"] == id)
                .unwrap();
            let words = if with_package {
                named.unwrap_or(plain)
            } else {
                plain
            };
            let expected = format!("After your move to this computer, one of your automations can't run yet:\n- ‹ {}: {words}.\n{FOOTER}", "界".repeat(78));
            assert_notice(&item, &expected);
        }
    }
}

/// The answer to an automation's card waits for the agent's next wake instead of opening one.
#[tokio::test]
async fn an_answer_to_an_automations_card_rides_along() {
    let fixture = Fixture::new();
    fixture.add_agent(CARDS_AGENT);
    let readers = fixture.readers();
    for (kind, reason, expected) in [
        (
            "approved",
            None,
            "The user approved your automation \"Disk watch\"; it runs now.",
        ),
        (
            "approved",
            Some("paused"),
            "The user approved your automation \"Disk watch\". It's paused and runs once it's resumed.",
        ),
        (
            "declined",
            None,
            "The user declined your automation \"Disk watch\". It stays off; if they want it after all, install a new version of it.",
        ),
        (
            "declined",
            Some("key_missing"),
            "Your automation \"Disk watch\" stays off, because the key it needs wasn't approved.",
        ),
        (
            "card_ended",
            None,
            "The approval card of your automation \"Disk watch\" ended without an answer. Install it again to ask the user once more.",
        ),
    ] {
        let mut flow = json!({"flow_id": "disk-watch", "title": "Disk watch"});
        if let Some(reason) = reason {
            flow["reason"] = json!(reason);
        }
        let id = format!("{CARDS_AGENT}:card-{}:{kind}", reason.unwrap_or("plain"));
        let request = json!({
            "notice_id": id, "agent_id": CARDS_AGENT, "kind": kind, "at_ms": 1000, "flows": [flow],
        });
        let body = canonical_body_bytes(&request).unwrap();
        assert_eq!(
            deliver(&readers, "basal", FLOW_OWNER_CARDS, &body).await,
            "ack"
        );
        let item = fixture
            .pending(CARDS_AGENT)
            .into_iter()
            .find(|item| item.source["notice_id"] == id)
            .unwrap();
        assert_notice(&item, expected);
        assert_eq!(
            item.notice.attention,
            cortexkit_role_agent_inbox::post::Attention::Ride
        );
    }
}

#[tokio::test]
async fn flow_owner_cards_retries_until_the_head_is_local_and_dedupes_across_restart() {
    use prefrontal_core_store::entorhinal_residence::EntorhinalResidence;
    use prefrontal_core_store::inbox::DndLayerKey;

    let fixture = Fixture::new();
    let request = waiting(json!([{"flow_id":"some-flow", "title":"One", "reason":"not_ready"}]));
    let body = canonical_body_bytes(&request).unwrap();
    let readers = fixture.readers();
    assert_eq!(
        deliver(&readers, "basal", FLOW_OWNER_CARDS, &body).await,
        "nak"
    );
    fixture.add_agent(CARDS_AGENT);
    let claim = EntorhinalResidence {
        agent_id: CARDS_AGENT.into(),
        status: "held_here".into(),
        holder: None,
        holder_box: None,
        holder_name: None,
        epoch: 1,
        observed_at_ms: 1000,
    };
    fixture
        .store
        .record_entorhinal_residence_with_move_state(&claim, Some(true))
        .unwrap();
    assert_eq!(
        deliver(&readers, "basal", FLOW_OWNER_CARDS, &body).await,
        "nak"
    );
    assert!(fixture.pending(CARDS_AGENT).is_empty());
    fixture
        .store
        .record_entorhinal_residence_with_move_state(&claim, Some(false))
        .unwrap();
    for _ in 0..2 {
        assert_eq!(
            deliver(&readers, "basal", FLOW_OWNER_CARDS, &body).await,
            "ack"
        );
    }
    let items = fixture.pending(CARDS_AGENT);
    assert_eq!(items.len(), 1);
    let id = items[0].item_id.clone();
    let now = crate::clock::now_ms();
    fixture
        .store
        .inbox_dnd_set(
            &DndLayerKey::UserAgent(CARDS_AGENT.into()),
            now + 60_000,
            now,
        )
        .unwrap()
        .unwrap();
    let listing = fixture.store.inbox_listing(CARDS_AGENT, now).unwrap();
    assert!(listing
        .entries
        .iter()
        .any(|entry| entry.item.item_id == id && entry.held));
    fixture.conn.execute(
        "UPDATE inbox_item SET state='landed', landing_kind='body', notice_state='named', terminal_at_ms=3001 WHERE item_id=?1", [&id],
    ).unwrap();
    drop(readers);
    let fixture = fixture.reopen();
    assert_eq!(
        deliver(&fixture.readers(), "basal", FLOW_OWNER_CARDS, &body).await,
        "ack"
    );
    assert!(fixture.pending(CARDS_AGENT).is_empty());
    let receipts: i64 = fixture
        .conn
        .query_row("SELECT count(*) FROM flow_sink_receipt", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(receipts, 1);
    let item = fixture.store.inbox_get(&id).unwrap().unwrap();
    assert_eq!(
        item.state,
        cortexkit_role_agent_inbox::read::ItemState::Landed
    );
}

#[tokio::test]
async fn flow_owner_cards_acks_unknown_kinds_and_heads_that_cannot_receive() {
    use prefrontal_core_store::entorhinal_residence::EntorhinalResidence;

    let fixture = Fixture::new();
    fixture.add_agent(CARDS_AGENT);
    let mut request =
        waiting(json!([{"flow_id":"some-flow", "title":"One", "reason":"not_ready"}]));
    let readers = fixture.readers();
    request["kind"] = json!("future_kind");
    assert_eq!(
        deliver(
            &readers,
            "basal",
            FLOW_OWNER_CARDS,
            &canonical_body_bytes(&request).unwrap()
        )
        .await,
        "ack"
    );
    assert!(fixture.pending(CARDS_AGENT).is_empty());
    request["kind"] = json!("waiting_after_move");
    fixture
        .store
        .record_entorhinal_residence(&EntorhinalResidence {
            agent_id: CARDS_AGENT.into(),
            status: "held_elsewhere".into(),
            holder: None,
            holder_box: None,
            holder_name: None,
            epoch: 1,
            observed_at_ms: 1000,
        })
        .unwrap();
    assert_eq!(
        deliver(
            &readers,
            "basal",
            FLOW_OWNER_CARDS,
            &canonical_body_bytes(&request).unwrap()
        )
        .await,
        "ack"
    );
    assert!(fixture.pending(CARDS_AGENT).is_empty());
    fixture
        .conn
        .execute(
            "UPDATE agent SET terminal_reason='deleted', terminal_at_ms=2000 WHERE agent_id=?1",
            [CARDS_AGENT],
        )
        .unwrap();
    fixture
        .conn
        .execute(
            "DELETE FROM entorhinal_residence WHERE agent_id=?1",
            [CARDS_AGENT],
        )
        .unwrap();
    assert_eq!(
        deliver(
            &readers,
            "basal",
            FLOW_OWNER_CARDS,
            &canonical_body_bytes(&request).unwrap()
        )
        .await,
        "ack"
    );
    assert!(fixture.pending(CARDS_AGENT).is_empty());
}

#[tokio::test]
async fn flow_owner_cards_refuses_other_senders_and_invalid_inline_bodies() {
    let fixture = Fixture::new();
    fixture.add_agent(CARDS_AGENT);
    let readers = fixture.readers();
    let flow = json!({"flow_id":"some-flow", "title":"One", "reason":"not_ready"});
    let request = waiting(json!([flow.clone()]));
    assert_eq!(
        crate::flow_owner_cards::dispatch(
            &fixture.store,
            Some("reserved:aft"),
            request.clone(),
            3000
        ),
        Err(ReadFailure::Permanent)
    );
    let canonical = canonical_body_bytes(&request).unwrap();
    assert_eq!(
        deliver(&readers, "aft", FLOW_OWNER_CARDS, &canonical).await,
        "term"
    );
    assert!(fixture.pending(CARDS_AGENT).is_empty());

    let mut noncanonical = canonical.clone();
    noncanonical.push(b' ');
    assert_eq!(
        deliver(&readers, "basal", FLOW_OWNER_CARDS, &noncanonical).await,
        "term"
    );
    for invalid in [waiting(json!([])), waiting(json!(vec![flow; 21]))] {
        assert_eq!(
            deliver(
                &readers,
                "basal",
                FLOW_OWNER_CARDS,
                &canonical_body_bytes(&invalid).unwrap()
            )
            .await,
            "term"
        );
    }
    for field in ["notice_id", "agent_id", "flows"] {
        let mut invalid = request.clone();
        if field == "flows" {
            invalid["flows"][0]["flow_id"] = json!("flow\nother");
        } else {
            invalid[field] = json!("id\nother");
        }
        assert_eq!(
            deliver(
                &readers,
                "basal",
                FLOW_OWNER_CARDS,
                &canonical_body_bytes(&invalid).unwrap()
            )
            .await,
            "term"
        );
    }
    assert!(fixture.pending(CARDS_AGENT).is_empty());
    assert_eq!(
        deliver(&readers, "basal", FLOW_OWNER_CARDS, &canonical).await,
        "ack"
    );
    assert_eq!(fixture.pending(CARDS_AGENT).len(), 1);
}

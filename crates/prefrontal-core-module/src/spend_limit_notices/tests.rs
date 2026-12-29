use super::*;
use prefrontal_base::inbox::render::{render_item, EmptyTemplateCatalog, RenderMode};
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};
use rusqlite::Connection;
use std::collections::VecDeque;
use std::future::ready;

const NOW: i64 = 1767268808000;
const OWNER: &str = "astrocyte";
const WATCH: &[u8] = include_bytes!("../../fixtures/spend-limit-notice-v1/subscribe.notice.json");
const EVENTS: &[u8] = include_bytes!("../../fixtures/spend-limit-notice-v1/events.reply.json");

#[test]
fn spend_limit_notice_catalog_selects_present_providers_by_capability() {
    use subc_client_rs::CatalogList;
    use subc_control::{CatalogEntry, CatalogState};

    let mut budget = CatalogEntry::new("alternative-owner", vec![], vec![]);
    budget.capabilities = Some(serde_json::from_value(json!({"provides":["budget/v1"]})).unwrap());
    budget.state = Some(CatalogState::Stopped);
    let no_budget = CatalogEntry::new("astrocyte", vec![], vec![]);
    let mut catalog = CatalogList {
        generation: 1,
        modules: vec![no_budget, budget],
        subc_ops: vec![],
    };
    assert!(subscription::present_providers(&catalog).is_empty());
    catalog.modules[1].state = Some(CatalogState::Running);
    assert_eq!(
        subscription::present_providers(&catalog)
            .into_iter()
            .collect::<Vec<_>>(),
        ["alternative-owner"]
    );
}

#[test]
fn catalog_state_recorded_drain_keeps_the_budget_subscription_owner() {
    let mut list: subc_client_rs::CatalogList = serde_json::from_slice(include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/catalog-state-v1/catalog-list.accepting.reply.json"
    )))
    .unwrap();
    // Give the recorded entry the budget capability to exercise owner selection.
    list.modules[0]
        .capabilities
        .as_mut()
        .unwrap()
        .provides
        .push(cortexkit_role_budget::CONTRACT.into());
    assert_eq!(
        subscription::present_providers(&list)
            .into_iter()
            .collect::<Vec<_>>(),
        ["sample-reader"],
    );
}

struct Fixture {
    store: AlfonsoCoreStore,
    conn: Connection,
    _dir: ScratchDir,
}

impl Fixture {
    fn new() -> Self {
        let dir = ScratchDir::new("spend-limit-notices");
        let path = dir.join("store.db");
        let store = open_migrated_for_tests(&dev_descriptor(
            "spend-limit-notices",
            path.to_string_lossy(),
        ))
        .unwrap();
        let conn = Connection::open(path).unwrap();
        conn.execute_batch(r#"INSERT OR IGNORE INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES('sample-local','local','local');
            INSERT INTO agent(agent_id,name,tag,role,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms)
            SELECT 'example-alfonso','Example Alfonso','example','assistant',machine_id,'broca','{"session":"sample-session"}',1,'live',1,1
            FROM machine_binding WHERE binding_kind='local';"#).unwrap();
        Self {
            store,
            conn,
            _dir: dir,
        }
    }

    fn feed(&self) -> Feed<'_> {
        Feed {
            store: &self.store,
            owner: OWNER,
        }
    }

    fn counts(&self) -> (i64, i64) {
        self.conn
            .query_row(
                "SELECT (SELECT count(*) FROM inbox_item), (SELECT count(*) FROM user_notice)",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap()
    }
}

#[tokio::test]
async fn spend_limit_notice_resumes_at_last_committed_row_and_drains_watch() {
    let f = Fixture::new();
    let mut sample = decode_page(EVENTS).unwrap();
    let pending = sample.rows.pop().unwrap();
    let through = sample.through.clone();
    let mut pushed = Vec::new();
    let mut pages = VecDeque::from([Ok(sample), Err("owner disconnected".into())]);
    let mut requested = Vec::new();
    let result = f
        .feed()
        .drain(
            None,
            |after| {
                requested.push(after);
                ready(pages.pop_front().unwrap())
            },
            || NOW,
            |id, _| ready(pushed.push(id)),
        )
        .await;
    assert_eq!(result.unwrap_err(), "owner disconnected");
    assert_eq!(requested, [None, Some("c1".into())]);
    assert_eq!(
        f.store.spend_limit_cursor(OWNER).unwrap().as_deref(),
        Some("c1")
    );
    assert_eq!(f.counts(), (0, 1));

    // A new follower starts from SQLite, not the failed page's high watermark.
    let mut pages = VecDeque::from([
        EventPage {
            rows: vec![pending],
            through: through.clone(),
        },
        EventPage {
            rows: vec![],
            through,
        },
    ]);
    for after in ["c1", "c2"] {
        f.feed()
            .drain(
                Some(WATCH),
                |cursor| {
                    assert_eq!(cursor.as_deref(), Some(after));
                    ready(Ok(pages.pop_front().unwrap()))
                },
                || NOW,
                |id, _| ready(pushed.push(id)),
            )
            .await
            .unwrap();
    }
    assert_eq!(
        f.store.spend_limit_cursor(OWNER).unwrap().as_deref(),
        Some("c2")
    );
    assert_eq!(f.counts(), (1, 1));
    assert_eq!(pushed.len(), 1);
}

#[tokio::test]
async fn spend_limit_notice_failure_rolls_back_both_deliveries_and_cursor() {
    let f = Fixture::new();
    let mut page: Value = serde_json::from_slice(EVENTS).unwrap();
    page["result"]["rows"][0]["agent_id"] = json!("example-alfonso");
    f.conn
        .execute_batch(
            "CREATE TRIGGER reject_notice BEFORE INSERT ON user_notice
        BEGIN SELECT RAISE(ABORT, 'test notice write failure'); END;",
        )
        .unwrap();
    let read = |_| ready(decode_page(&serde_json::to_vec(&page).unwrap()));
    let result = f
        .feed()
        .drain(
            None,
            read,
            || NOW,
            |_, _| -> std::future::Ready<()> { panic!("no committed notice") },
        )
        .await;
    assert!(result.unwrap_err().contains("test notice write failure"));
    assert_eq!(f.counts(), (0, 0));
    assert_eq!(f.store.spend_limit_cursor(OWNER).unwrap(), None);

    f.conn.execute_batch("DROP TRIGGER reject_notice").unwrap();
    let mut pushed = Vec::new();
    f.feed()
        .drain(None, read, || NOW, |id, _| ready(pushed.push(id)))
        .await
        .unwrap();
    assert_eq!(f.counts(), (2, 1));
    assert_eq!(pushed.len(), 1);
}

#[tokio::test]
async fn spend_limit_notice_skips_a_head_held_elsewhere_and_namespaces_owner_replacement() {
    let f = Fixture::new();
    f.conn
        .execute_batch(
            "INSERT INTO entorhinal_residence(agent_id,status,epoch,observed_at_ms)
        VALUES('example-alfonso','held_elsewhere',1,1);",
        )
        .unwrap();
    let read = |cursor| {
        assert_eq!(cursor, None);
        ready(decode_page(EVENTS))
    };
    for owner in [OWNER, "replacement-owner"] {
        let feed = Feed {
            store: &f.store,
            owner,
        };
        feed.drain(None, read, || NOW, |_, _| ready(()))
            .await
            .unwrap();
        assert_eq!(
            f.store.spend_limit_cursor(owner).unwrap().as_deref(),
            Some("c2")
        );
    }
    assert_eq!(f.counts(), (0, 2));
}

#[tokio::test]
async fn spend_limit_notice_real_handler_samples() {
    // The notice names moments in the computer's time zone.
    std::env::set_var("TZ", "UTC");
    let f = Fixture::new();
    f.feed()
        .drain(
            Some(WATCH),
            |_| ready(decode_page(EVENTS)),
            || NOW,
            |_, _| ready(()),
        )
        .await
        .unwrap();
    let item_id: String = f
        .conn
        .query_row("SELECT item_id FROM inbox_item", [], |row| row.get(0))
        .unwrap();
    let item = f.store.inbox_get(&item_id).unwrap().unwrap();
    let head = render_item(&item, None, RenderMode::Idle, &EmptyTemplateCatalog).unwrap();
    let app = crate::notice_app::list(&f.store, &json!({}), NOW).unwrap();
    let push = f
        .store
        .schedule_user_notice_attention(|| NOW)
        .unwrap()
        .unwrap();
    assert!(!push.summary);
    let push = crate::manager_runtime::notice_push_plaintext(&f.store, &push, NOW);
    assert_eq!(push["severity"], "attention");
    let samples = json!({"samples":[
        {"name":"head-pending", "text":head},
        {"name":"app-refused", "method":"notice.list", "params":{}, "result":app},
        {"name":"phone-push-refused", "payload":push}
    ]});
    if let Some(path) = std::env::var_os("SPEND_LIMIT_NOTICE_SAMPLE_OUT") {
        std::fs::write(
            path,
            format!("{}\n", serde_json::to_string_pretty(&samples).unwrap()),
        )
        .unwrap();
    } else {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors/spend-limit-notice-v1/spend-limit-notice.json");
        let recorded: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        assert_eq!(samples, recorded);
    }
}

#[tokio::test]
async fn first_follow_does_not_announce_crossings_whose_period_already_reset() {
    let f = Fixture::new();
    let page = decode_page(EVENTS).unwrap();
    // Both sample crossings name a daily limit that resets at this time.
    let reset = page.rows[0].limit.resets_at_ms as i64;
    assert!(page
        .rows
        .iter()
        .all(|row| row.limit.resets_at_ms as i64 == reset));
    let mut pages = VecDeque::from([Ok(page)]);
    let mut woken = Vec::new();
    // The first follow happens a day after that reset (a first deploy after
    // limits exist, or a store whose cursor row is gone).
    let later = reset + 86_400_000;
    f.feed()
        .drain(
            None,
            |after| {
                assert_eq!(after, None);
                ready(pages.pop_front().unwrap())
            },
            || later,
            |id, _| ready(woken.push(id)),
        )
        .await
        .unwrap();
    // Control: the follower still advances past the replayed rows.
    assert_eq!(
        f.store.spend_limit_cursor(OWNER).unwrap().as_deref(),
        Some("c2")
    );
    // (head inbox notices, person notices): none should describe a reset limit.
    assert_eq!(
        f.counts(),
        (0, 0),
        "stale crossings were announced; person notices woken: {woken:?}"
    );
    assert!(woken.is_empty());
}

#[tokio::test]
async fn first_follow_delivers_a_still_open_crossing_once() {
    let f = Fixture::new();
    let mut sample = decode_page(EVENTS).unwrap();
    let mut expired = sample.rows.pop().unwrap();
    expired.limit.resets_at_ms = NOW as u64 - 1;
    let mut current = sample.rows.pop().unwrap();
    current.agent_id = expired.agent_id.clone();
    let mut pages = VecDeque::from([
        (None, vec![expired], "c1"),
        (Some("c2"), vec![current], "c3"),
    ]);
    let mut woken = Vec::new();
    f.feed()
        .drain(
            None,
            |after| {
                let (expected, rows, through) = pages.pop_front().unwrap();
                assert_eq!(after.as_deref(), expected);
                ready(Ok(EventPage {
                    rows,
                    through: through.into(),
                }))
            },
            || NOW,
            |id, _| ready(woken.push(id)),
        )
        .await
        .unwrap();
    assert!(pages.is_empty());
    assert_eq!(
        f.store.spend_limit_cursor(OWNER).unwrap().as_deref(),
        Some("c1")
    );
    assert_eq!(f.counts(), (1, 1));

    f.feed()
        .drain(
            Some(br#"{"events_cursor":"c3"}"#),
            |after| {
                assert_eq!(after.as_deref(), Some("c1"));
                ready(Ok(EventPage {
                    rows: vec![],
                    through: "c3".into(),
                }))
            },
            || NOW,
            |id, _| ready(woken.push(id)),
        )
        .await
        .unwrap();
    assert_eq!(
        f.store.spend_limit_cursor(OWNER).unwrap().as_deref(),
        Some("c3")
    );
    assert_eq!(f.counts(), (1, 1));
    assert_eq!(woken.len(), 1);
}

#[tokio::test]
async fn empty_first_follow_saves_a_cursor_and_skips_crossings_that_reset_during_downtime() {
    let f = Fixture::new();
    let wake = |_, _| -> std::future::Ready<()> { panic!("no notices to push") };
    f.feed()
        .drain(
            None,
            |after| {
                assert_eq!(after, None);
                ready(Ok(EventPage {
                    rows: vec![],
                    through: "empty-start".into(),
                }))
            },
            || NOW,
            wake,
        )
        .await
        .unwrap();
    assert_eq!(
        f.store.spend_limit_cursor(OWNER).unwrap().as_deref(),
        Some("empty-start")
    );

    let mut page = Some(decode_page(EVENTS).unwrap());
    let reset = page.as_ref().unwrap().rows[0].limit.resets_at_ms as i64;
    f.feed()
        .drain(
            Some(WATCH),
            |after| {
                assert_eq!(after.as_deref(), Some("empty-start"));
                ready(Ok(page.take().unwrap()))
            },
            || reset,
            wake,
        )
        .await
        .unwrap();
    assert_eq!(
        f.store.spend_limit_cursor(OWNER).unwrap().as_deref(),
        Some("c2")
    );
    assert_eq!(f.counts(), (0, 0));
}

#[tokio::test]
async fn a_cursor_that_the_owner_no_longer_knows_starts_over_and_tells_nothing_twice() {
    let refusal = |code: &str| {
        subc_client_rs::CallError::Module(subc_protocol::ErrorBody::new(code, "not a cursor"))
    };
    let read_error = subscription::read_error;
    assert!(matches!(
        read_error(&refusal("invalid_request"), true),
        ReadError::UnknownCursor
    ));
    for (code, resumes) in [("invalid_request", false), ("internal", true)] {
        assert!(matches!(
            read_error(&refusal(code), resumes),
            ReadError::Other(_)
        ));
    }

    let f = Fixture::new();
    let follow = |pages: Vec<Result<EventPage, ReadError>>| {
        let mut pages = VecDeque::from(pages);
        let f = &f;
        async move {
            let mut requested = Vec::new();
            let result = f
                .feed()
                .drain(
                    None,
                    |after| {
                        requested.push(after);
                        ready(pages.pop_front().unwrap())
                    },
                    || NOW,
                    |_, _| ready(()),
                )
                .await;
            (result, requested)
        }
    };
    let sample = || decode_page(EVENTS).unwrap();
    follow(vec![Ok(sample())]).await.0.unwrap();
    let told = f.counts();
    let cursor = f.store.spend_limit_cursor(OWNER).unwrap();
    assert!(cursor.is_some());

    let (result, requested) = follow(vec![Err(ReadError::UnknownCursor), Ok(sample())]).await;
    result.unwrap();
    assert_eq!(requested, [cursor.clone(), None]);
    assert_eq!(f.counts(), told);
    assert_eq!(f.store.spend_limit_cursor(OWNER).unwrap(), cursor);

    let (result, requested) = follow(vec![
        Err(ReadError::UnknownCursor),
        Err(ReadError::UnknownCursor),
    ])
    .await;
    assert!(result.is_err());
    assert_eq!(requested.len(), 2, "a refused start must not loop");
}

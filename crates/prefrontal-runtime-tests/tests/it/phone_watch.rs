//! The store side of the phone watches: every input table a watch is woken by
//! reports its commits through the change feed (trigger writes and WITHOUT
//! ROWID tables included, rolled-back writes excluded), and the store readers
//! behind the replaced reads read only declared input tables.
//!
//! The watches themselves run in the core binary; their end-to-end tests,
//! including the same input-set check through the real dispatch path, live
//! beside them in `src/phone_watch.rs`.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use prefrontal_core::ask::store::AskStore;
use prefrontal_core::ask::types::RecordAskInput;
use prefrontal_core::rooms::store::RoomStore;
use prefrontal_core::rooms::types::{CreateRoomInput, RoomIdentity, RoomKind};
use prefrontal_core_store::change_journal::{feed_observed_tables, JournalOp, FEED_ONLY_INPUTS};
use prefrontal_core_store::{dev_descriptor, AlfonsoCoreStore};
use serde_json::json;

static NEXT_DATABASE: AtomicU64 = AtomicU64::new(0);

fn fresh_store(label: &str) -> (AlfonsoCoreStore, std::path::PathBuf) {
    let serial = NEXT_DATABASE.fetch_add(1, Ordering::Relaxed);
    let path = prefrontal_test_support::scratch_root().join(format!(
        "prefrontal-phone-watch-{label}-{}-{serial}.sqlite",
        std::process::id()
    ));
    let store = prefrontal_core_store::open_migrated_for_tests(&dev_descriptor(
        &format!("phone-watch-{label}-{}-{serial}", std::process::id()),
        path.to_string_lossy().to_string(),
    ))
    .expect("open phone watch fixture store");
    (store, path)
}

fn record_ask(store: &AlfonsoCoreStore, id: &str, session: &str) {
    let input: RecordAskInput = serde_json::from_value(json!({
        "requestID": id, "recipientKind": "user", "askerSessionID": session,
        "question": "Proceed?", "askedAt": 1000
    }))
    .unwrap();
    store.record(&input).unwrap();
}

fn board_owner() -> RoomIdentity {
    RoomIdentity::new("opencode", "ses_board_owner")
}

/// A store with at least one row in as many observed tables as the public
/// writers reach: asks, a channel room with events and members, a board with
/// a status block (and its generation counters), and an agent.
fn seeded_store(label: &str) -> (AlfonsoCoreStore, std::path::PathBuf) {
    let (store, path) = fresh_store(label);
    record_ask(&store, "ask-seed", "ses_seed");
    let mut room = CreateRoomInput::meeting("Seed room", vec![]);
    room.room_id = Some("rm_seed".into());
    room.mode = RoomKind::Channel;
    room.chair_display_name = Some("Host".into());
    room.now = Some(1_800_000_000_000);
    store
        .create_room_with_events(&RoomIdentity::new("opencode", "ses_host"), &room)
        .unwrap();
    store
        .seed_board_agent_for_tests(
            "ag_board_owner",
            &board_owner(),
            prefrontal_core_store::agent_registry::AgentRole::Head,
        )
        .unwrap();
    store
        .board_owner_post(
            &board_owner(),
            &serde_json::from_value(json!({
                "lane": "status", "kind": "status",
                "props": {"text": "Working", "state": "focused"},
                "blockId": "seed-status", "sendId": "seed-status-1"
            }))
            .unwrap(),
        )
        .unwrap();
    store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "INSERT INTO agent (agent_id, name, tag, role, created_at_ms, updated_at_ms)
                 VALUES ('agt_seed', 'Seed', 'seed', 'assistant', 1, 1)",
                [],
            )?;
            conn.execute(
                "INSERT INTO effect_intent (effect_id, effect_type, owner_provider, intent_epoch,
                     payload_json, status, created_at)
                 VALUES ('effect-seed', 'seed', 'opencode:provider', 1, '{}', 'sent_pending', 1)",
                [],
            )
        })
        .unwrap();
    let fleet: serde_json::Value = serde_json::from_str(include_str!(
        "../../../prefrontal-core-module/tests/fixtures/agent-registry/fleet-join.json"
    ))
    .unwrap();
    store
        .replace_agent_placement(&serde_json::from_value(fleet["placement"].clone()).unwrap())
        .unwrap();
    (store, path)
}

fn physical_tables(store: &AlfonsoCoreStore) -> BTreeSet<String> {
    store
        .with_board_write_for_test(|conn| {
            conn.prepare("SELECT name FROM sqlite_schema WHERE type = 'table'")?
                .query_map([], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<BTreeSet<_>>>()
        })
        .unwrap()
}

/// Rewrite one existing row of `table` in place through the store's writer.
/// Returns false when the table has no row to rewrite.
fn touch_one_row(store: &AlfonsoCoreStore, table: &str) -> bool {
    if table == "board_change_log" {
        // The audit log is append-only; a genuine board operation writes it.
        store.board_owner_post(&board_owner(), &serde_json::from_value(json!({"lane":"status","kind":"status","blockId":"seed-status","props":{"text":"Log probe"},"sendId":"log-probe"})).unwrap()).unwrap();
        return true;
    }
    store
        .with_board_write_for_test(|conn| {
            let column: String = conn.query_row(
                &format!("SELECT name FROM pragma_table_info('{table}') ORDER BY cid LIMIT 1"),
                [],
                |row| row.get(0),
            )?;
            let changed = conn.execute(
                &format!(
                    "UPDATE \"{table}\" SET \"{column}\" = \"{column}\"
                     WHERE \"{column}\" IS (SELECT \"{column}\" FROM \"{table}\" LIMIT 1)"
                ),
                [],
            )?;
            Ok(changed > 0)
        })
        .unwrap()
}

#[test]
fn every_observed_watch_input_table_wakes_a_subscription_to_it() {
    let (store, _path) = seeded_store("wakes");
    let physical = physical_tables(&store);
    let mut woken = Vec::new();
    let mut unseeded = Vec::new();
    for table in feed_observed_tables() {
        if !physical.contains(table) {
            continue;
        }
        let subscription = store.change_feed().subscribe(Some(&[table]));
        if !touch_one_row(&store, table) {
            unseeded.push(table);
            continue;
        }
        let wake = subscription
            .wait_timeout(Duration::from_secs(2))
            .unwrap_or_else(|| panic!("a write to {table} published nothing"));
        assert!(wake.tables.contains(table), "{table}: {wake:?}");
        woken.push(table);
    }
    // The WITHOUT ROWID board-generation tables are among those woken: the
    // feed's triggers fire where SQLite's update hook does not.
    for table in ["board_owner_generation", "board_generation_state"] {
        assert!(
            woken.contains(&table),
            "{table} not covered: woken {woken:?}"
        );
    }
    // Every journal op's tables and the board counters are reachable here.
    for op in JournalOp::ALL {
        let reached = op
            .input_tables()
            .iter()
            .filter(|table| woken.contains(table))
            .count();
        assert!(reached > 0, "{op:?}: no input table was exercised");
    }
    // A table this fixture has no row in is still observed: the writer
    // carries the feed's insert, update and delete triggers on it.
    for table in &unseeded {
        let triggers: BTreeSet<String> = store
            .with_board_write_for_test(|conn| {
                conn.prepare(
                    "SELECT name FROM sqlite_temp_schema WHERE type = 'trigger' AND tbl_name = ?1",
                )?
                .query_map([table], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<BTreeSet<_>>>()
            })
            .unwrap();
        for kind in ["i", "u", "d"] {
            let name = format!("core_change_feed_touch_{kind}_{table}");
            assert!(
                triggers.contains(&name),
                "{table} lacks {name}: {triggers:?}"
            );
        }
    }
    assert!(
        woken.len() >= 10,
        "woken {woken:?}, without rows to rewrite {unseeded:?}"
    );
}

#[test]
fn a_subscription_hears_only_its_own_tables() {
    let (store, _path) = seeded_store("filter");
    let rooms = store.change_feed().subscribe(Some(&["rooms"]));
    record_ask(&store, "ask-other-table", "ses_seed");
    assert!(rooms.wait_timeout(Duration::from_millis(300)).is_none());
}

#[test]
fn a_rolled_back_write_publishes_nothing_and_a_woken_reader_sees_the_commit() {
    let (store, _path) = seeded_store("rollback");
    let asks = store
        .change_feed()
        .subscribe(Some(JournalOp::PendingAsks.input_tables()));
    let failed = store.with_board_write_for_test(|conn| {
        conn.execute(
            "UPDATE ask_requests SET question = 'rolled back' WHERE request_id = 'ask-seed'",
            [],
        )?;
        Err::<(), _>(rusqlite::Error::InvalidQuery)
    });
    assert!(failed.is_err());
    assert!(asks.wait_timeout(Duration::from_millis(300)).is_none());
    record_ask(&store, "ask-committed", "ses_seed");
    let wake = asks
        .wait_timeout(Duration::from_secs(2))
        .expect("commit published");
    assert!(wake.tables.contains("ask_requests"));
    // The commit is visible to a new reader once the feed reports it.
    let pending = store.list_pending_for_user(Some("ses_seed")).unwrap();
    assert!(pending.iter().any(|ask| ask.request_id == "ask-committed"));
}

#[test]
fn a_trigger_write_to_an_ask_wakes_the_pending_ask_watch() {
    let (store, _path) = seeded_store("trigger");
    store.persist_answer("ask-seed", "yes", 2000).unwrap();
    store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "INSERT INTO effect_intent (effect_id, effect_type, owner_provider, intent_epoch,
                     payload_json, status, created_at)
                 VALUES ('ask-answer-ask-seed', 'ask_answer', 'opencode:provider', 1, '{}',
                     'sent_pending', 2000)",
                [],
            )
        })
        .unwrap();
    // Subscribe to ask_requests alone: only migration 309's trigger, firing
    // on the effect_intent update below, writes it.
    let asks = store.change_feed().subscribe(Some(&["ask_requests"]));
    store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE effect_intent SET status = 'completed', settled_at = 3000,
                     result_json = '{}' WHERE effect_id = 'ask-answer-ask-seed'",
                [],
            )
        })
        .unwrap();
    let wake = asks
        .wait_timeout(Duration::from_secs(2))
        .expect("the trigger's ask write is published");
    assert!(wake.tables.contains("ask_requests"), "{wake:?}");
    let ask = store.get("ask-seed").unwrap().unwrap();
    assert_eq!(ask.consumed_at, Some(3000), "the trigger ran");
}

#[test]
fn a_board_change_wakes_the_board_versions_watch_through_its_counters() {
    let (store, _path) = seeded_store("board");
    let boards = store.change_feed().subscribe(Some(FEED_ONLY_INPUTS));
    store
        .board_owner_post(
            &board_owner(),
            &serde_json::from_value(json!({
                "lane": "status", "kind": "status",
                "props": {"text": "Reviewing", "state": "focused"},
                "blockId": "seed-status", "sendId": "seed-status-2"
            }))
            .unwrap(),
        )
        .unwrap();
    let wake = boards
        .wait_timeout(Duration::from_secs(2))
        .expect("the board write bumps a generation counter");
    assert!(
        wake.tables
            .iter()
            .any(|table| FEED_ONLY_INPUTS.contains(&table.as_str())),
        "{wake:?}"
    );
}

/// Tables `read` reaches outside `declared`, found by refusing reads of one
/// table at a time and counting whether the refusal fired.
fn reads_outside(
    store: &AlfonsoCoreStore,
    declared: &BTreeSet<String>,
    prepare: &dyn Fn(&AlfonsoCoreStore),
    read: &dyn Fn(&AlfonsoCoreStore),
) -> Vec<String> {
    static DENIED: AtomicUsize = AtomicUsize::new(0);
    let mut outside = Vec::new();
    for table in physical_tables(store) {
        if declared.contains(&table) {
            continue;
        }
        prepare(store);
        DENIED.store(0, Ordering::SeqCst);
        let leaked: &'static str = Box::leak(table.clone().into_boxed_str());
        store.deny_sql_table_read(leaked, &DENIED);
        read(store);
        store.clear_sql_fault();
        if DENIED.load(Ordering::SeqCst) > 0 {
            outside.push(table);
        }
    }
    outside
}

#[test]
fn the_store_readers_behind_each_replaced_read_read_only_declared_inputs() {
    let (store, _path) = seeded_store("inputs");
    let operator = prefrontal_core_store::operator_identity();
    let mut fleet: Vec<&str> = prefrontal_core_store::fleet_status_input_tables()
        .into_iter()
        .collect();
    // The fleet read also takes manager_task's row of read_input_revision. That
    // row is moved only by manager_task's own triggers, in the commit that
    // changes the task, so a manager_task wake already covers it.
    fleet.push("read_input_revision");
    // Per-owner generations let a fleet read reuse unchanged boards. The
    // board inputs already wake the fleet; subscribing to their derived
    // generation bumps as well would defeat reuse on board-only wakes.
    fleet.push("board_owner_generation");
    let cases: Vec<(&str, Vec<&str>, Box<dyn Fn(&AlfonsoCoreStore)>)> = vec![
        (
            "pending asks",
            JournalOp::PendingAsks
                .input_tables()
                .iter()
                .chain(JournalOp::PendingAsks.stable_read_tables())
                .copied()
                .collect(),
            Box::new(|store| {
                for ask in store.list_pending_for_user(None).unwrap_or_default() {
                    let _ = store.ask_wire_projection(&ask);
                }
            }),
        ),
        (
            "fleet status",
            fleet,
            Box::new(|store| {
                let _ =
                    store.read_fleet_status(&prefrontal_core_store::FleetGroup::ALL.into(), None);
            }),
        ),
        (
            "room list",
            JournalOp::RoomList.input_tables().to_vec(),
            Box::new(move |store| {
                for kind in [None, Some(RoomKind::Board)] {
                    for row in store.list_rooms_for_user(kind).unwrap_or_default() {
                        let _ = store.room_permissions(&row.room.room_id, &operator, true);
                    }
                }
            }),
        ),
        (
            "board versions",
            FEED_ONLY_INPUTS.to_vec(),
            Box::new(|store| {
                let _ = store.board_agent_versions(&["ag_board_owner"]);
            }),
        ),
    ];
    // Board inputs carry the store's board-generation triggers, which bump
    // the counters board.versions_watch is woken by in the same commit.
    let generation_covered: BTreeSet<String> = store
        .with_board_write_for_test(|conn| {
            conn.prepare(
                "SELECT DISTINCT tbl_name FROM sqlite_schema
                 WHERE type = 'trigger' AND name LIKE 'board_generation_%'",
            )?
            .query_map([], |row| row.get::<_, String>(0))?
            .collect::<rusqlite::Result<BTreeSet<_>>>()
        })
        .unwrap();
    let bump = AtomicU64::new(0);
    // A board write before each board read makes it a cold render that reads
    // every board input, not a cached version.
    let board_bump = |store: &AlfonsoCoreStore| {
        let index = bump.fetch_add(1, Ordering::SeqCst);
        store
            .board_owner_post(
                &board_owner(),
                &serde_json::from_value(json!({
                    "lane": "status", "kind": "status",
                    "props": {"text": format!("probe {index}"), "state": "focused"},
                    "blockId": "seed-status", "sendId": format!("probe-{index}")
                }))
                .unwrap(),
            )
            .unwrap();
    };
    let nothing = |_: &AlfonsoCoreStore| {};
    let mut failures = Vec::new();
    for (name, declared, read) in &cases {
        let mut declared: BTreeSet<String> = declared.iter().map(|t| t.to_string()).collect();
        // The fleet names the few rows of the settings that it watches, not the whole table.
        if declared.contains("fonso_admission_config") {
            declared.insert("module_config".to_owned());
        }
        let prepare: &dyn Fn(&AlfonsoCoreStore) = if *name == "board versions" {
            declared.extend(generation_covered.iter().cloned());
            &board_bump
        } else {
            &nothing
        };
        // Each probe must be able to fail: the reader reaches at least one
        // table, so refusing everything outside is not vacuous.
        let reached = reads_outside(&store, &BTreeSet::new(), prepare, read.as_ref());
        assert!(!reached.is_empty(), "{name} read nothing");
        let outside = reads_outside(&store, &declared, prepare, read.as_ref());
        if !outside.is_empty() {
            failures.push(format!("{name}: {outside:?}"));
        }
    }
    assert!(failures.is_empty(), "undeclared reads: {failures:?}");
}

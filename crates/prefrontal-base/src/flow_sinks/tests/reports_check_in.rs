use super::cutover::run_stamp;
use super::*;
use crate::flow_approvals::{fixture::ready_cache, RevocationDelivery, RevokedInstalls};
use crate::projects_consumer::DisabledProjectsConsumer;
use prefrontal_core::rooms::{BoardUpdateInput, RoomIdentity};
use prefrontal_core_store::agent_registry::AgentRole;
use std::{cmp::Reverse, collections::BTreeMap};
use subc_protocol::scope::ScopeStamp;

const SUPERVISOR: &str = "agent_supervisor";
const PINE: &str = "agent_pine";
const EMPTY: &str = "agent_empty";
const NOW: i64 = 1_800_000_000_000;

struct Fixture {
    store: Arc<AlfonsoCoreStore>,
    holder: Arc<StatusLineHolder>,
    revoked: Arc<RevokedInstalls>,
    _delivery: RevocationDelivery,
    _dir: prefrontal_core_store::ScratchDir,
}

impl Fixture {
    async fn new() -> Self {
        let dir = prefrontal_core_store::ScratchDir::new("reports-check-in");
        let descriptor = prefrontal_core_store::dev_descriptor(
            "reports-check-in",
            dir.join("store.db").to_string_lossy(),
        );
        let store =
            Arc::new(prefrontal_core_store::open_cut_migrated_for_tests(&descriptor).unwrap());
        let (revoked, delivery) = ready_cache().await;
        let fixture = Self {
            store,
            holder: Arc::default(),
            revoked,
            _delivery: delivery,
            _dir: dir,
        };
        fixture.agent(SUPERVISOR, "Supervisor", None);
        fixture
    }

    fn agent(&self, id: &str, name: &str, supervisor: Option<&str>) {
        self.store
            .seed_board_boot_agent_for_tests(id, id, AgentRole::Head)
            .unwrap();
        self.sql(|c| c.execute("UPDATE agent_identity_replica_agent SET name=?2, supervisor_agent_id=?3 WHERE agent_id=?1",
            rusqlite::params![id, name, supervisor]).map(|_| ()));
    }

    fn sql(&self, f: impl FnOnce(&rusqlite::Connection) -> rusqlite::Result<()>) {
        self.store.with_board_write_for_test(f).unwrap();
    }

    fn ask(&self, agent: &str, id: &str, question: &str, at: i64) {
        self.sql(|c| {
            c.execute(
                "INSERT INTO ask_requests
            (request_id, recipient_kind, asker_session_id, asker_agent_id, question, asked_at)
            VALUES (?1, 'user', ?2, ?2, ?3, ?4)",
                rusqlite::params![id, agent, question, at],
            )
            .map(|_| ())
        });
    }

    fn board(&self, agent: &str, at: i64, operations: Vec<Value>) -> Vec<Value> {
        self.store
            .board_owner_update(
                &RoomIdentity::new("opencode", agent),
                &BoardUpdateInput {
                    ops: operations,
                    now: Some(at),
                },
            )
            .unwrap()
            .results
            .into_iter()
            .map(|row| {
                assert!(row.get("result").is_some(), "{row}");
                row["result"].clone()
            })
            .collect()
    }

    async fn read_as(
        &self,
        principal: Option<&str>,
        stamp: Option<&ScopeStamp>,
        params: Value,
    ) -> Result<Value, SinkError> {
        dispatch_live_with_revocations(
            &self.store,
            &self.holder,
            &DisabledProjectsConsumer,
            principal,
            BOARD_REPORTS_CHECK_IN_OP,
            params,
            NOW as u64,
            Some(self.revoked.clone()),
            stamp,
        )
        .await
    }

    async fn read(&self, params: Value) -> Value {
        self.read_as(
            Some("reserved:basal"),
            Some(&stamp(Some(SUPERVISOR))),
            params,
        )
        .await
        .unwrap()
    }
}

fn stamp(agent: Option<&str>) -> ScopeStamp {
    run_stamp("daily-check-in", Some("daily-check-in-install"), agent)
}

fn lane(title: &str, items: Value) -> Value {
    json!({"op":"lane", "lane":{"title":title,"status":"","items":items}})
}

fn find_report<'a>(reply: &'a Value, agent: &str) -> &'a Value {
    reply["reports"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["agent_id"] == agent)
        .unwrap()
}

fn overdue_item(text: &str, offset: i64) -> Value {
    json!({"text":text,"state":"active","eta_ms":NOW - offset})
}

fn normalize_sample_item_ids(value: &mut Value, ids: &BTreeMap<String, String>) {
    match value {
        Value::Array(values) => values
            .iter_mut()
            .for_each(|row| normalize_sample_item_ids(row, ids)),
        Value::Object(object) => {
            if let Some(id) = object.get_mut("item_id") {
                *id = json!(ids[id.as_str().unwrap()]);
            }
            for value in object.values_mut() {
                normalize_sample_item_ids(value, ids);
            }
            if let Some(changes) = object.get_mut("changed").and_then(Value::as_array_mut) {
                // Equal-time rows tie by item ID. Apply the same ordering after
                // replacing the random IDs with reproducible ones.
                changes.sort_by_key(|row| {
                    (
                        Reverse(row["changed_at_ms"].as_i64().unwrap()),
                        row["item_id"].as_str().unwrap().to_owned(),
                    )
                });
            }
        }
        _ => {}
    }
}

#[tokio::test]
async fn reports_check_in_real_handler_samples() {
    let f = Fixture::new().await;
    f.agent(PINE, "PINE", Some(SUPERVISOR));
    f.agent(EMPTY, "QUIET", Some(SUPERVISOR));
    f.agent("agent_grandchild", "Grandchild", Some(PINE));
    f.agent("agent_unrelated", "Unrelated", None);
    for (id, name) in [("agent_retired", "Retired"), ("agent_archived", "Archived")] {
        f.agent(id, name, Some(SUPERVISOR));
    }
    for id in [
        SUPERVISOR,
        "agent_grandchild",
        "agent_unrelated",
        "agent_retired",
        "agent_archived",
    ] {
        f.board(
            id,
            NOW - 4000,
            vec![lane(
                "Private",
                json!([overdue_item("outside this check-in", 100)]),
            )],
        );
        f.ask(id, &format!("ask_{id}"), "Not a report's ask", NOW - 4000);
    }
    let first = f.board(PINE, NOW - 3000, vec![lane("Launch", json!([
        overdue_item("Ship release notes", 500),
        overdue_item("Cancel backup task", 1000),
        {"text":"Confirm staging handoff","state":"blocked","wait":{"ref":"peer:agent_supervisor"}},
        {"text":"Still being written","state":"active"},
        {"text":"Done items are not overdue","state":"done","eta_ms":NOW - 200},
    ]))]);
    let first = &first[0];
    let id = |index: usize| first["items"][index]["id"].as_str().unwrap();
    let lane_id = first["blockId"].as_str().unwrap();
    f.ask(
        PINE,
        "ask_publish",
        "Should I publish the notes now?",
        NOW - 2500,
    );
    f.ask(PINE, "ask_closed", "Closed question", NOW - 2400);
    f.sql(|c| c.execute_batch("UPDATE ask_requests SET answered_at=1 WHERE request_id='ask_closed';
        UPDATE agent_identity_replica_agent SET terminal_reason='deleted',terminal_at_ms=1 WHERE agent_id='agent_retired';
        INSERT INTO entorhinal_residence (agent_id,status,epoch,observed_at_ms)
        VALUES ('agent_archived','archived',1,1), ('agent_pine','held_elsewhere',1,1);"));

    let full = f.read(json!({})).await;
    assert_eq!(full["reset"], true);
    assert_eq!(full["reports"].as_array().unwrap().len(), 2);
    let pine = find_report(&full, PINE);
    assert_eq!(pine["changed"], json!([]));
    assert_eq!(pine["overdue"][0]["item_id"], id(0));
    assert_eq!(pine["overdue"][1]["item_id"], id(1));
    assert_eq!(pine["overdue"].as_array().unwrap().len(), 2);
    assert_eq!(pine["blocked"][0]["wait"]["ref"], "peer:agent_supervisor");
    assert!(!pine["blocked"][0]["wait"]["label"]
        .as_str()
        .unwrap()
        .is_empty());
    assert_eq!(
        pine["asks_to_person"],
        json!([{"ask_id":"ask_publish","question":"Should I publish the notes now?","filed_at_ms":NOW - 2500}])
    );
    let empty = find_report(&full, EMPTY);
    assert_eq!(
        empty,
        &json!({"agent_id":EMPTY,"name":"QUIET","changed":[],"overdue":[],"blocked":[],"asks_to_person":[],
        "omitted":{"changed":0,"overdue":0,"blocked":0,"asks_to_person":0}})
    );

    // Let the resident writer change the board, then read the locally held rows as a moved report again.
    f.sql(|c| c.execute_batch("DELETE FROM entorhinal_residence WHERE agent_id='agent_pine';"));
    let replace = |notes: &str| {
        json!({"op":"lane","lane":{"id":lane_id,"title":"Launch","status":"","items":[
            {"id":id(0),"text":notes,"state":"done"},
            {"id":id(2),"text":"Confirm staging handoff","state":"blocked","wait":{"ref":"peer:agent_supervisor"}},
            {"id":id(3),"text":"Draft is in review","state":"active"},
            {"id":id(4),"text":"Done items are not overdue","state":"done"},
        ]}})
    };
    f.board(
        PINE,
        NOW - 1500,
        vec![
            json!({"op":"item","lane":lane_id,"item":id(0),"state":"done"}),
            replace("Ship release notes"),
        ],
    );
    let added = f.board(PINE, NOW - 1000, vec![
        replace("Release notes shipped"),
        json!({"op":"add_item","lane":lane_id,"item":{"text":"Send announcement","state":"pending"}}),
    ]);
    f.sql(|c| {
        c.execute_batch(
            "INSERT INTO entorhinal_residence (agent_id,status,epoch,observed_at_ms)
        VALUES ('agent_pine','held_elsewhere',2,2);",
        )
    });
    f.agent("agent_new", "New report", Some(SUPERVISOR));
    let delta = f.read(json!({"cursor":full["cursor"]})).await;
    assert_eq!(delta["reset"], false);
    assert_eq!(find_report(&delta, "agent_new")["reset_report"], true);
    let changed = &find_report(&delta, PINE)["changed"];
    let changed = changed.as_array().unwrap();
    assert_eq!(changed.len(), 4);
    assert!(changed
        .windows(2)
        .all(|rows| rows[0]["changed_at_ms"].as_i64().unwrap()
            >= rows[1]["changed_at_ms"].as_i64().unwrap()));
    let change = |id: &str| changed.iter().find(|row| row["item_id"] == id).unwrap();
    let completed = change(id(0));
    assert_eq!(completed["previous_state"], "active");
    assert_eq!(completed["state"], "done");
    assert_eq!(completed["text"], "Release notes shipped");
    let added_id = added[1]["item"]["id"].as_str().unwrap();
    let added = change(added_id);
    assert!(added["previous_state"].is_null());
    assert_eq!(added["state"], "pending");
    assert_eq!(change(id(1))["state"], "removed");
    assert_eq!(change(id(3))["text"], "Draft is in review");
    let steady = f.read(json!({"cursor":delta["cursor"]})).await;
    assert_eq!(find_report(&steady, PINE)["changed"], json!([]));
    assert!(find_report(&steady, "agent_new")
        .get("reset_report")
        .is_none());
    assert_eq!(
        f.read(json!({"cursor":"not a cursor"})).await["reset"],
        true
    );
    let different_supervisor = f
        .read_as(
            Some("reserved:basal"),
            Some(&stamp(Some(PINE))),
            json!({"cursor":delta["cursor"]}),
        )
        .await
        .unwrap();
    assert_eq!(different_supervisor["reset"], true);
    assert_eq!(
        different_supervisor["reports"][0]["agent_id"],
        "agent_grandchild"
    );
    for params in [
        json!({"cursor":3}),
        json!({"cursor":null}),
        json!({"agent_id":PINE}),
    ] {
        assert_eq!(
            f.read_as(
                Some("reserved:basal"),
                Some(&stamp(Some(SUPERVISOR))),
                params
            )
            .await
            .unwrap_err()
            .code,
            "request_invalid"
        );
    }

    f.agent("agent_bulk", "BULK", Some(SUPERVISOR));
    let rows = (1..=22)
        .map(|offset| overdue_item(&format!("Duty {offset}"), offset))
        .collect::<Vec<_>>();
    let bulk_write = f.board(
        "agent_bulk",
        NOW - 4000,
        vec![lane("Scheduled duties", json!(rows))],
    );
    for n in 1..=22 {
        f.ask(
            "agent_bulk",
            &format!("ask_bulk_{n}"),
            "Please confirm the duty schedule",
            NOW - n,
        );
    }
    let omitted = f.read(json!({"cursor":delta["cursor"]})).await;
    let bulk = find_report(&omitted, "agent_bulk");
    assert_eq!(bulk["overdue"].as_array().unwrap().len(), 20);
    assert_eq!(bulk["overdue"][0]["text"], "Duty 1");
    assert_eq!(bulk["overdue"][19]["text"], "Duty 20");
    assert_eq!(bulk["omitted"]["overdue"], 2);
    assert_eq!(bulk["asks_to_person"][19]["ask_id"], "ask_bulk_20");
    assert_eq!(bulk["omitted"]["asks_to_person"], 2);
    let denied = f
        .read_as(Some("reserved:basal"), Some(&stamp(None)), json!({}))
        .await
        .unwrap_err();
    assert_eq!(denied.code, "not_permitted");
    assert_eq!(
        f.read_as(None, None, json!({})).await.unwrap_err().code,
        "not_permitted"
    );
    let mut sample = json!({"full_snapshot":full, "delta":delta, "empty_report":empty, "omitted":omitted,
        "not_permitted":{"code":denied.code,"message":denied.message}});
    let ids = (0..5)
        .map(id)
        .chain([added_id])
        .chain(
            bulk_write[0]["items"]
                .as_array()
                .unwrap()
                .iter()
                .map(|row| row["id"].as_str().unwrap()),
        )
        .enumerate()
        .map(|(index, id)| (id.to_owned(), format!("it_{:016x}", index + 1)))
        .collect();
    normalize_sample_item_ids(&mut sample, &ids);
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/board-reports-check-in-v1/reports-check-in.json");
    let bytes = serde_json::to_string_pretty(&sample).unwrap() + "\n";
    if std::env::var_os("RECORD_BOARD_REPORTS_CHECK_IN").is_some() {
        std::fs::write(&path, &bytes).unwrap();
    }
    assert_eq!(std::fs::read_to_string(path).unwrap(), bytes);
}

#[tokio::test]
async fn reports_check_in_reply_has_a_byte_budget_not_just_row_limits() {
    let f = Fixture::new().await;
    for n in 0..8 {
        let agent = format!("agent_{n}");
        f.agent(&agent, &format!("Report {n}"), Some(SUPERVISOR));
        let rows: Vec<_> = (1..=22)
            .map(|offset| overdue_item(&format!("{offset} {}", "🧱".repeat(150)), offset))
            .collect();
        f.board(
            &agent,
            NOW - 4000,
            vec![lane("Large work items", json!(rows))],
        );
    }
    let reply = f.read(json!({})).await;
    // Removing only the byte budget would return eight complete 20-row lists,
    // which cross 64 KiB even though every row is within its individual size limit.
    assert!(reply.to_string().len() < 64 * 1024);
    let reports = reply["reports"].as_array().unwrap();
    assert_eq!(reports.len(), 8);
    assert_eq!(reports[0]["overdue"].as_array().unwrap().len(), 20);
    assert_eq!(reports[7]["overdue"], json!([]));
    assert_eq!(reports[7]["omitted"]["overdue"], 22);
    for (n, report) in reports.iter().enumerate() {
        assert_eq!(report["name"], format!("Report {n}"));
        let rows = report["overdue"].as_array().unwrap();
        assert_eq!(
            rows.len() as u64 + report["omitted"]["overdue"].as_u64().unwrap(),
            22
        );
        for (index, row) in rows.iter().enumerate() {
            assert_eq!(row["eta_ms"], NOW - index as i64 - 1);
        }
    }
    assert_eq!(
        f.read(json!({"cursor":reply["cursor"]})).await["reset"],
        false
    );
}

#[tokio::test]
async fn reports_check_in_resets_when_the_cursor_is_ahead_of_the_local_board() {
    let f = Fixture::new().await;
    f.agent(PINE, "PINE", Some(SUPERVISOR));
    f.board(
        PINE,
        NOW - 4000,
        vec![lane(
            "Launch",
            json!([overdue_item("Ship release notes", 500)]),
        )],
    );
    let before = f.read(json!({})).await;
    f.sql(|c| c.execute_batch("UPDATE board SET op_seq=0 WHERE agent='agent_pine';"));
    let after = f.read(json!({"cursor":before["cursor"]})).await;
    assert_eq!(after["reset"], true);
    assert_eq!(find_report(&after, PINE)["changed"], json!([]));
}

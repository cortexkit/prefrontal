use rusqlite::params;
use serde_json::{json, Value};

use crate::{dev_descriptor, open_migrated_for_tests, AlfonsoCoreStore, ScratchDir};

const DAY: i64 = 86_400_000;
const NOW: i64 = 100 * DAY;

fn panel_with_copies() -> String {
    let member = |slot: u64| {
        json!({"routeKey":format!("p/m{slot}"), "promptParams":{
            "panel_id":"panel", "panel_slot":slot, "routing_answer":{"decision_id":format!("d{slot}")},
            "panel_record":{"answer":{"panel_id":"panel"},"history":[]},
        }})
    };
    json!([member(0), Value::Null, member(2)]).to_string()
}

fn copies(store: &AlfonsoCoreStore, consults: &str) -> i64 {
    store
        .with_read(|conn| {
            conn.query_row(
                "SELECT count(*) FROM panel_round
                 WHERE consult_id GLOB ?1 AND instr(panel_json,'\"panel_record\"')>0",
                [consults],
                |row| row.get(0),
            )
        })
        .unwrap()
}

#[test]
fn ended_rounds_lose_their_member_records_ten_at_a_time_and_are_read_once() {
    let scratch = ScratchDir::new("ended-panel-records");
    let store = open_migrated_for_tests(&dev_descriptor(
        "ended-panel-records",
        scratch.path().join("store.db").to_string_lossy(),
    ))
    .unwrap();
    store
        .with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let consult = |id: &str, phase: &str, ended_at: i64, rounds: i64| {
                tx.execute(
                    "INSERT INTO consult (consult_id,consult_kind,caller_kind,caller_directory,prompt_json,resolved_scope_json,phase,created_at,updated_at,caller_origin_dir,caller_project_id,caller_project_id_provisional,caller_project_id_provisional_since) VALUES (?1,'verdict','test','/tmp','{}','{}',?2,1,1,'/tmp','fixture-project',0,NULL)",
                    params![id, phase],
                )?;
                tx.execute(
                    "INSERT INTO consult_terminal_tombstone VALUES (?1,'done','test',?2,?2)",
                    params![id, ended_at],
                )?;
                for round in 0..rounds {
                    tx.execute(
                        "INSERT INTO panel_round (consult_id,round,panel_json,runner_up_json,admission_snapshot_ref,evidence_watermark,created_at) VALUES (?1,?2,?3,'[]','a',0,1)",
                        params![id, round, panel_with_copies()],
                    )?;
                }
                Ok::<_, rusqlite::Error>(())
            };
            consult("old-a", "done", DAY, 7)?;
            consult("old-b", "failed", 2 * DAY, 5)?;
            // Its owner reopened it after the end was recorded.
            consult("reopened", "fanout", 3 * DAY, 1)?;
            consult("recent", "done", NOW - 6 * DAY, 1)?;
            tx.commit()
        })
        .unwrap();
    let lap = |now: i64| store.prune_raw_consult_attempts(now, 7, 128).unwrap();

    lap(NOW);
    assert_eq!(copies(&store, "old-*"), 2, "one step takes ten rounds");
    lap(NOW);
    assert_eq!(copies(&store, "old-*"), 0);
    assert_eq!(copies(&store, "reopened"), 1);
    assert_eq!(copies(&store, "recent"), 1);
    let panel: Value = store
        .with_read(|conn| {
            conn.query_row(
                "SELECT panel_json FROM panel_round WHERE consult_id='old-b' AND round=4",
                [],
                |row| row.get::<_, String>(0),
            )
        })
        .map(|raw| serde_json::from_str(&raw).unwrap())
        .unwrap();
    assert!(panel[1].is_null(), "an empty seat keeps its place: {panel}");
    assert_eq!(
        panel[2]["promptParams"],
        json!({"panel_id":"panel", "panel_slot":2, "routing_answer":{"decision_id":"d2"}})
    );

    // Nothing below the stored floor is examined again, and a step without new
    // rounds writes nothing.
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE panel_round SET panel_json=?1 WHERE consult_id='old-a' AND round=0",
                [panel_with_copies()],
            )
            .map(|_| ())
        })
        .unwrap();
    let writes = store.writer_access_call_count();
    lap(NOW);
    assert_eq!(store.writer_access_call_count(), writes);
    assert_eq!(copies(&store, "old-a"), 1);

    lap(NOW + 2 * DAY);
    assert_eq!(copies(&store, "recent"), 0);
}

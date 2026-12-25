//! A computer that kept a Fonso's data after the Fonso left, without recording
//! the departure, takes the Fonso back: the carried rows replace every local
//! row an export of the Fonso from this computer would select. A row that is
//! not the Fonso's, and a head still held here, keep refusing.

use super::carried_content::inbox;
use super::*;
use prefrontal_core::rooms::types::{BoardPostInput, RoomIdentity};
use rusqlite::params;
use std::collections::BTreeMap;

const RUNNING_HERE: &str = "This Fonso is still running on this computer.";
const MOVING_FROM_HERE: &str =
    "Agent Coordination is already moving this Fonso from this computer.";

/// Seed `rig` like a computer the Fonso left without recording the cut: its
/// binding and plan journal (generations 0-6), runner observation and model
/// remain, the residence columns are empty, and Entorhinal holds it elsewhere.
fn seed_leftover(rig: &Rig) {
    rig.sql(
        "INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,project_root,model_json,plan_json,plan_identity,adopted_at_ms,created_at_ms,updated_at_ms)
            VALUES('head','runner','pi','leftover-session','/leftover','{}','{}','leftover-plan',1,1,1);
        WITH RECURSIVE g(n) AS (SELECT 0 UNION ALL SELECT n+1 FROM g WHERE n<6)
        INSERT INTO runner_head_journal(agent_id,generation,plan_identity,effects_json,immediate)
            SELECT 'head',n,'leftover-plan','[]',0 FROM g;
        INSERT INTO runner_head_observation(agent_id,observation_json) VALUES('head','{\"leftover\":true}');
        INSERT INTO head_model(agent_id,provider,model_id,from_json,changed_at_ms) VALUES('head','provider','leftover-model','{}',1);",
    );
    put_elsewhere(rig);
}

fn count(rig: &Rig, sql: &str) -> i64 {
    rig.conn().query_row(sql, [], |r| r.get(0)).unwrap()
}

fn leftover_rows(rig: &Rig) -> [i64; 4] {
    [
        count(rig, "SELECT count(*) FROM runner_head_binding WHERE agent_id='head' AND native_session='leftover-session'"),
        count(rig, "SELECT count(*) FROM runner_head_journal WHERE agent_id='head' AND plan_identity='leftover-plan'"),
        count(rig, "SELECT count(*) FROM runner_head_observation WHERE agent_id='head' AND observation_json='{\"leftover\":true}'"),
        count(rig, "SELECT count(*) FROM head_model WHERE agent_id='head'"),
    ]
}

#[tokio::test]
async fn leftover_head_binding_is_at_cut_and_the_move_back_replaces_it() {
    let (a, b) = two_stores();
    seed_leftover(&b);
    crate::runtime_tests::agent_move::results::finished_consult(
        &b,
        "left-behind",
        "leftover-session",
    );
    assert_eq!(leftover_rows(&b), [1, 7, 1, 1]);
    let receiver = Receiver::new(&b);

    // A row that is not the leftover Fonso's keeps its collision check, and
    // the refusal names the table.
    let collided = format!("{:032x}", 30);
    let (_, door) = export(&a, &collided).await;
    b.sql("INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,asker_agent_id,question,asked_at) VALUES('head-ask','user','other-session','other','local',1)");
    let refusal = receive(&b, &door, &receiver, "agent_data.import", &collided)
        .await
        .unwrap_err();
    assert_eq!(refusal.code, RefusalCode::LocalAdvanced, "{refusal:?}");
    assert!(refusal.message.contains("ask_requests"), "{refusal:?}");
    assert!(!b.store.agent_move_reserved(AGENT).unwrap());
    assert_eq!(leftover_rows(&b), [1, 7, 1, 1]);
    a.call(&door, "agent_data.abort", &request(&collided))
        .await
        .unwrap();
    // The same ask asked by the leftover Fonso is its own row, so the carried
    // ask replaces it.
    b.sql("UPDATE ask_requests SET asker_session_id='leftover-session',asker_agent_id='head' WHERE request_id='head-ask'");

    let (_, door) = export(&a, CUT).await;
    assert_eq!(
        b.call(&door, "agent_data.diverged", &request(CUT))
            .await
            .unwrap(),
        json!({"refs":[{"state":"at_cut"}]})
    );
    receive(&b, &door, &receiver, "agent_data.import", CUT)
        .await
        .unwrap();
    // Import only stages the move; the leftover stays until activation.
    assert_eq!(leftover_rows(&b), [1, 7, 1, 1]);
    // Entorhinal records the agent as held here before it activates the move.
    b.sql("UPDATE entorhinal_residence SET status='held_here',epoch=43 WHERE agent_id='head'");
    receive(&b, &door, &receiver, "agent_data.activate", CUT)
        .await
        .unwrap();
    let binding = b.store.runner_head_binding(AGENT).unwrap().unwrap();
    assert_eq!(binding.native_session, "session");
    let consult = b.store.get_consult("left-behind").unwrap().unwrap();
    assert_eq!(consult.caller_session.as_deref(), Some("session"));
    assert_eq!(leftover_rows(&b), [0, 0, 0, 0]);
    assert_eq!(
        count(&b, "SELECT count(*) FROM ask_requests WHERE request_id='head-ask' AND asker_session_id='session' AND question='Carried?'"),
        1
    );
    refcounts(&a, &b);
}

/// Queue peer deliveries for the Fonso on `rig`, each `(delivery_id, committed_order)`.
fn deliveries(rig: &Rig, rows: &[(&str, i64)]) {
    let conn = rig.conn();
    prefrontal_core_store::bus_peer::register_functions(&conn).unwrap();
    let body = br#"{"kind":"peer_message","from_agent":"Other","content":"queued"}"#;
    for (id, order) in rows {
        conn.execute("INSERT INTO agent_delivery(agent_id,delivery_id,canonical_request_hash,
               canonical_body_bytes,urgency,state,accepted_disposition,committed_order,queued_at_ms,expires_at_ms)
               VALUES('head',?1,?2,?3,'normal','accepted_queued','queued',?4,3,200)",
            params![id, "a".repeat(64), body.as_slice(), order]).unwrap();
    }
}

/// The Fonso's rows on `rig` in the carried tables the next test seeds,
/// read independently of the move code.
fn agent_rows(rig: &Rig) -> BTreeMap<&'static str, Vec<String>> {
    let conn = rig.conn();
    [
        ("agent_delivery", "SELECT delivery_id||':'||committed_order FROM agent_delivery WHERE agent_id='head' ORDER BY 1"),
        ("inbox_item", "SELECT item_id||':'||state FROM inbox_item WHERE target_kind='head' AND target_id='head' ORDER BY 1"),
        ("inbox_receipt", "SELECT idempotency_key FROM inbox_receipt WHERE target_kind='head' AND target_id='head' ORDER BY 1"),
        ("board", "SELECT agent FROM board WHERE agent='head'"),
        ("board_reserved_id", "SELECT id FROM board_reserved_id WHERE agent='head' ORDER BY 1"),
        ("board_change_log", "SELECT seq||':'||ordinal||':'||subject_id FROM board_change_log WHERE agent='head' ORDER BY seq,ordinal"),
        ("agent_configuration", "SELECT persona_id||':'||revision FROM agent_configuration WHERE agent_id='head'"),
        ("agent_configuration_item", "SELECT kind||':'||item_id FROM agent_configuration_item WHERE agent_id='head' ORDER BY 1"),
    ]
    .into_iter()
    .map(|(table, sql)| {
        let rows = conn
            .prepare(sql)
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<rusqlite::Result<Vec<String>>>()
            .unwrap();
        (table, rows)
    })
    .collect()
}

#[tokio::test]
async fn move_back_replaces_every_leftover_row_including_secondary_key_clashes() {
    let (a, b) = two_stores();
    // The holder's copy: deliveries committed in order 1 and 2, inbox items
    // with their receipts, a board with history, and a configuration.
    deliveries(&a, &[("carried-1", 1), ("carried-2", 2)]);
    inbox(&a, "ordinary", "shared-key", json!({}));
    inbox(&a, "ordinary", "carried-only", json!({}));
    let status: BoardPostInput = serde_json::from_value(json!({
        "lane":"status", "kind":"status", "blockId":"status.main", "sendId":"status-1",
        "props":{"text":"Carried status"}, "now":10,
    }))
    .unwrap();
    a.store
        .board_owner_post(&RoomIdentity::new("pi", "session"), &status)
        .unwrap();
    super::configuration::seed(&a);

    // The leftover copy here: other delivery ids under the same committed
    // orders, an inbox item and receipt under a key the holder also used, a
    // board whose history uses the same sequence numbers, and a configuration.
    deliveries(
        &b,
        &[("leftover-1", 1), ("leftover-2", 2), ("leftover-3", 3)],
    );
    inbox(&b, "ordinary", "shared-key", json!({}));
    inbox(&b, "ordinary", "leftover-only", json!({}));
    b.sql(
        "INSERT INTO board(agent,op_seq) VALUES('head',2);
        INSERT INTO board_seen(agent,seen_seq) VALUES('head',2);
        INSERT INTO board_reserved_id(agent,id,occurrence_key) VALUES('head','leftover-id','leftover-occurrence');
        INSERT INTO board_change_log(agent,seq,ordinal,subject_kind,subject_id,aspects,after_value,actor,occurred_at)
            VALUES('head',1,0,'block','leftover.status','[]','{}','{}',1),('head',2,0,'block','leftover.status','[]','{}','{}',2);
        INSERT INTO agent_configuration(agent_id,persona_id,revision,updated_at_ms,updated_by)
            VALUES('head','leftover-persona',1,5,'person');
        INSERT INTO agent_configuration_item(agent_id,kind,item_id,checked,delivery,served_by,unticked_tools_json,settings_json)
            VALUES('head','flow','leftover-flow',1,'pinned',NULL,NULL,NULL);",
    );
    seed_leftover(&b);
    let leftover_announcements = "SELECT count(*) FROM bus_outbox WHERE family='peer' AND object_kind='agent_delivery' AND object_key2 LIKE 'leftover-%'";
    assert_eq!(count(&b, leftover_announcements), 3);

    let expected = agent_rows(&a);
    assert_eq!(expected["agent_delivery"], ["carried-1:1", "carried-2:2"]);
    assert_eq!(expected["inbox_receipt"].len(), 2);
    assert!(!expected["board_change_log"].is_empty());
    assert_ne!(agent_rows(&b), expected);

    let receiver = Receiver::new(&b);
    let (_, door) = export(&a, CUT).await;
    receive(&b, &door, &receiver, "agent_data.import", CUT)
        .await
        .unwrap();
    b.sql("UPDATE entorhinal_residence SET status='held_here',epoch=43 WHERE agent_id='head'");
    receive(&b, &door, &receiver, "agent_data.activate", CUT)
        .await
        .unwrap();

    assert_eq!(agent_rows(&b), expected);
    assert_eq!(leftover_rows(&b), [0, 0, 0, 0]);
    assert_eq!(count(&b, leftover_announcements), 0);
    refcounts(&a, &b);
}

#[tokio::test]
async fn head_held_here_answers_advanced_with_a_reason_and_refuses_import() {
    let (a, b) = two_stores();
    let door = Door::default();
    a.call(&door, "agent_data.prepare", &request(OTHER_CUT))
        .await
        .unwrap();
    assert_eq!(
        a.call(&door, "agent_data.diverged", &request(CUT))
            .await
            .unwrap(),
        json!({"refs":[{"state":"advanced","reason":MOVING_FROM_HERE}]})
    );
    a.call(&door, "agent_data.abort", &request(OTHER_CUT))
        .await
        .unwrap();

    seed_leftover(&b);
    let receiver = Receiver::new(&b);
    let cases = [
        (
            "UPDATE entorhinal_residence SET status='held_here' WHERE agent_id='head'",
            "UPDATE entorhinal_residence SET status='held_elsewhere' WHERE agent_id='head'",
        ),
        (
            "UPDATE agent_residence SET residence_machine_id='local-machine',residence_harness='pi',residence_address_json='{\"session\":\"leftover-session\"}',residence_epoch=22,residence_state='live' WHERE agent_id='head'",
            "UPDATE agent_residence SET residence_machine_id=NULL,residence_harness=NULL,residence_address_json=NULL,residence_epoch=NULL,residence_state=NULL WHERE agent_id='head'",
        ),
    ];
    for (index, (held_here, undo)) in cases.into_iter().enumerate() {
        let cut = format!("{:032x}", index + 40);
        let (_, door) = export(&a, &cut).await;
        b.sql(held_here);
        assert_eq!(
            b.call(&door, "agent_data.diverged", &request(&cut))
                .await
                .unwrap(),
            json!({"refs":[{"state":"advanced","reason":RUNNING_HERE}]}),
            "{held_here}"
        );
        let refusal = receive(&b, &door, &receiver, "agent_data.import", &cut)
            .await
            .unwrap_err();
        assert_eq!(refusal.code, RefusalCode::LocalAdvanced, "{held_here}");
        assert!(!b.store.agent_move_reserved(AGENT).unwrap());
        assert_eq!(leftover_rows(&b), [1, 7, 1, 1]);
        a.call(&door, "agent_data.abort", &request(&cut))
            .await
            .unwrap();
        b.sql(undo);
    }
}

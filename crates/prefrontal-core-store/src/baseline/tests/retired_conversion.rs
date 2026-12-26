use super::*;
use crate::agent_move::{MoveRelease, MoveReleaseTarget, WRITE_FORMAT};
use serde_json::json;
use sha2::{Digest, Sha256};

const RETIRED: &[&str] = &[
    "board_cutover_identity",
    "board_cutover_inventory",
    "board_cutover_lost_flow_grant",
    "board_cutover_room",
    "board_history_ledger",
    "board_history_occurrence",
    "board_history_plan",
    "board_history_room",
    "board_room_cleanup",
    "board_unresolved_flow_wait",
    "catalog_flow_pack_agent",
    "directory_to_project_cutover_report",
    "external_peer_delivery",
    "harness_spelling_migration",
    "init_handoffs",
    "owned_execution_session",
    "registry_peer_inbox_backfill_log",
    "runner_head_conversion_phase",
    "runner_head_conversion_state",
    "runner_head_refresh_history",
    "runner_head_refresh_text",
    "work_relaunch_sweep",
];

fn measure_tables(conn: &Connection) {
    for table in RETIRED.iter().copied().chain([
        "board_reserved_id",
        "agent_move_cut",
        "agent_move_member",
        "agent_move_kept",
        "runner_head_binding",
    ]) {
        if !conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name=?1)",
                [table],
                |row| row.get::<_, bool>(0),
            )
            .unwrap()
        {
            continue;
        }
        let rows: i64 = conn
            .query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
                row.get(0)
            })
            .unwrap();
        let bytes: i64 = conn.query_row("SELECT coalesce(sum(pgsize),0) FROM dbstat WHERE name IN (SELECT name FROM sqlite_schema WHERE tbl_name=?1)", [table], |row| row.get(0)).unwrap();
        println!("{table}: {rows} rows, {bytes} allocated bytes (including indexes)");
    }
}

#[test]
fn retired_conversion_migration_preserves_ids_and_frozen_move() {
    for release in [false, true] {
        let scratch = ScratchDir::new("retired-conversion-migration");
        let path = scratch.path().join("store.db");
        reconcile_only(&path);
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch("PRAGMA foreign_keys=ON;
            INSERT INTO board(agent) VALUES('ordinary'),('frozen');
            INSERT INTO board_lane(agent,id,title,status,rev,position,updated_at,last_seq)
              VALUES('ordinary','ln_existing','Lane','active',1,0,1,1);
            INSERT INTO board_item(agent,id,lane_id,position,text,state,changed_at)
              VALUES('ordinary','it_existing','ln_existing',0,'Item','active',1);
            INSERT INTO board_block(agent,block_id,lane,kind,props,rev,updated_at,last_seq)
              VALUES('ordinary','status.main','status','status','{}',1,1,1);
            INSERT INTO board_cutover_identity VALUES
              ('ordinary','room','block','item',0,'it_existing'),
              ('ordinary','room','block','lane',1,'ln_existing'),
              ('ordinary','room','block','block',2,'status.main'),
              ('ordinary','room','block','absent',3,'it_0000000000000001'),
              ('frozen','room','block','absent',0,'it_0000000000000001');
            CREATE TABLE board_history_room(room_id TEXT REFERENCES board_cutover_room(room_id));
            CREATE TABLE board_room_cleanup(singleton INTEGER PRIMARY KEY,phase TEXT);
            INSERT INTO board_room_cleanup VALUES(1,'complete');
            INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,project_root,model_json,plan_json,plan_identity,created_at_ms,updated_at_ms,refresh_generation)
              VALUES('ordinary','runner','pi','session','/project','{}',json_object('body',printf('%.*c',65536,'x')),'plan',1,1,7);
            INSERT INTO runner_head_conversion_phase VALUES(1,'finalized');").unwrap();
        let header = json!({
            "format":WRITE_FORMAT, "agent_id":"frozen", "cut_id":"old-cut", "origin_machine_id":"old",
            "generation":1, "project_id":"project", "runner_module":"runner", "harness":"pi",
            "native_session":"session", "residence_epoch":1, "residence_address":{"session":"session"},
            "entorhinal_epoch":1, "inbox_cutoff":0, "counts":{"board":1,"board_cutover_identity":1},
        });
        conn.execute("INSERT INTO agent_move_cut(cut_id,agent_id,refs_json,step,header_json,last_request_at_ms)
              VALUES('old-cut','frozen','[]',?1,?2,1)", params![if release { "exported" } else { "none" },header.to_string()]).unwrap();
        let board = json!({"table":"board","row":{
            "agent":"frozen", "op_seq":0, "turn_final_questions_without_ask":0, "nudges":0,
            "stale_chip_shown":0, "status_truncations":0, "health_present":0
        }});
        let digest = format!("{:x}", Sha256::digest(serde_jcs::to_vec(&board).unwrap()));
        conn.execute("INSERT INTO agent_move_member VALUES ('old-cut','board','[\"frozen\"]',0,?1),
             ('old-cut','board_cutover_identity','[\"frozen\",\"room\",\"block\",\"absent\",0]',1,'legacy')", [digest]).unwrap();
        conn.execute_batch("INSERT INTO agent_move_freeze VALUES('frozen','old-cut',0,1);")
            .unwrap();
        if release {
            conn.execute_batch(
                "ALTER TABLE runner_head_binding DROP COLUMN refresh_json;
                DROP TABLE runner_head_refresh_history; DROP TABLE runner_head_refresh_text;",
            )
            .unwrap();
        } else {
            measure_tables(&conn);
        }
        drop(conn);

        let store = AlfonsoCoreStore::open_cut_release(&descriptor(&path)).unwrap();
        store.check_foreign_keys().unwrap();
        let conn = Connection::open(&path).unwrap();
        assert_eq!(
            recorded_versions(&conn).unwrap().get("dead_store_tables"),
            Some(&5)
        );
        assert_eq!(conn.query_row("SELECT length(plan_json),refresh_generation FROM runner_head_binding WHERE agent_id='ordinary'", [], |r| Ok((r.get::<_, i64>(0)?,r.get::<_, i64>(1)?))).unwrap(), (65_547, 7));
        for name in RETIRED {
            let references: i64 = conn
                .query_row(
                    "SELECT count(*) FROM sqlite_schema WHERE instr(sql,?1)>0",
                    [name],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(references, 0, "schema still refers to {name}");
        }
        let reservations: Vec<(String, String)> = conn
            .prepare("SELECT agent,id FROM board_reserved_id")
            .unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(
            reservations,
            [("ordinary".into(), "it_0000000000000001".into())]
        );
        assert!(conn
            .execute(
                "INSERT INTO board_reserved_id(agent,id) VALUES('frozen','fenced')",
                []
            )
            .is_err());
        if release {
            conn.execute("INSERT INTO agent_move_source_scope(cut_id,owner_module_id) VALUES('old-cut','prefrontal')", []).unwrap();
            let released = store
                .release_agent_move(
                    "old-cut",
                    MoveReleaseTarget::Holder(Some("other")),
                    &json!({}),
                    &json!({}),
                    2,
                )
                .unwrap();
            assert!(matches!(released, MoveRelease::Committed(_)));
            assert_eq!(
                conn.query_row("SELECT count(*) FROM board WHERE agent='frozen'", [], |r| r
                    .get::<_, i64>(0))
                    .unwrap(),
                0
            );
        } else {
            let resumed = store.agent_move_header("old-cut").unwrap().unwrap();
            assert_eq!(resumed.counts, [("board".into(), 1)].into());
            assert_eq!(
                store
                    .agent_move_snapshot(&resumed)
                    .unwrap()
                    .unwrap()
                    .records
                    .len(),
                1
            );
            assert!(store
                .abort_agent_move(
                    "frozen",
                    "old-cut",
                    &json!([]),
                    &json!({}),
                    &json!({}),
                    2,
                    None
                )
                .unwrap());
            assert_eq!(
                conn.query_row("SELECT count(*) FROM board WHERE agent='frozen'", [], |r| r
                    .get::<_, i64>(0))
                    .unwrap(),
                1
            );
        }
        assert_eq!(
            conn.query_row("SELECT count(*) FROM agent_move_freeze", [], |r| r
                .get::<_, i64>(0))
                .unwrap(),
            0
        );
    }
}

use std::ffi::{c_void, CStr};

use rusqlite::{ffi, Connection, OpenFlags};
use serde_json::json;

use super::super::{fleet_status_in, FleetRead};
use super::*;
use crate::{agent_registry::AgentRole, AlfonsoCoreStore, KeepForLaterChange, ScratchDir};

fn fixture() -> AlfonsoCoreStore {
    let dir = ScratchDir::new("fleet-board-reuse");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "fleet-board-reuse",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap()
    .with_test_scratch(dir);
    store
        .replace_agent_placement(
            &serde_json::from_value(
                json!({"watermark":"1","last_success_ms":1,"lag_ms":0,"projects":[]}),
            )
            .unwrap(),
        )
        .unwrap();
    for i in 0..8 {
        let id = format!("fleet-{i:02}");
        store
            .seed_board_agent_for_tests(&id, &RoomIdentity::new("opencode", &id), AgentRole::Head)
            .unwrap();
    }
    store
        .with_board_write_for_test(|c| {
            c.execute_batch(
                "INSERT INTO board(agent) SELECT agent_id FROM agent;
         INSERT INTO board_lane(agent,id,title,status,rev,position,updated_at,last_seq)
            SELECT agent,'base','Base','active',1,0,1,1 FROM board;
         INSERT INTO board_item(agent,id,lane_id,position,text,state,changed_at)
            SELECT agent,'item','base',0,'item text','pending',1 FROM board;",
            )
        })
        .unwrap();
    store
}

fn board_group() -> BTreeSet<FleetGroup> {
    BTreeSet::from([FleetGroup::Board])
}

fn assert_matches_full(store: &AlfonsoCoreStore, baseline: &FleetRead, pass: &FleetRead) {
    let full = store.read_fleet_status(&board_group(), None).unwrap();
    let mut combined = pass.boards.clone().unwrap();
    for agent in &pass.reused_boards {
        assert!(combined
            .insert(
                agent.clone(),
                baseline.boards.as_ref().unwrap()[agent].clone()
            )
            .is_none());
    }
    assert!(pass.failures.is_empty(), "{:?}", pass.failures);
    assert_eq!(combined, full.boards.unwrap());
}

#[test]
fn fleet_board_item_commit_reads_only_the_changed_owners_items() {
    let store = fixture();
    let baseline = store.read_fleet_status(&board_group(), None).unwrap();
    let tables: Vec<_> = super::super::fleet_status_input_tables()
        .into_iter()
        .collect();
    let feed = store.change_feed().subscribe(Some(&tables));
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "UPDATE board_item SET state='active' WHERE agent='fleet-07' AND id='item'",
                [],
            )
        })
        .unwrap();
    let wake = feed.take().expect("board write wakes the fleet");
    assert_eq!(
        wake.tables.iter().map(String::as_str).collect::<Vec<_>>(),
        ["board_item"]
    );

    let path = store
        .with_read(|c| Ok(c.path().unwrap().to_owned()))
        .unwrap();
    let c = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let mut item_reads: Vec<String> = Vec::new();
    // The trace is synchronous on this connection and removed before the
    // vector it borrows goes out of scope.
    unsafe {
        assert_eq!(
            ffi::sqlite3_trace_v2(
                c.handle(),
                ffi::SQLITE_TRACE_STMT as u32,
                Some(trace_item_reads),
                (&mut item_reads as *mut Vec<String>).cast()
            ),
            ffi::SQLITE_OK
        );
    }
    let pass = (|| {
        let tx = c.unchecked_transaction()?;
        fleet_status_in(
            &tx,
            store.fleet_status_cut(),
            &board_group(),
            Some(&baseline.agents),
            baseline.board_stamp.as_deref(),
            &store,
        )
    })();
    unsafe {
        ffi::sqlite3_trace_v2(c.handle(), 0, None, std::ptr::null_mut());
    }
    let pass = pass.unwrap();
    assert_eq!(item_reads.len(), 1, "{item_reads:?}");
    assert!(
        item_reads[0].contains("agent = 'fleet-07'"),
        "{item_reads:?}"
    );
    assert_eq!(pass.reused_boards.len(), 7);
    assert_eq!(
        pass.boards.as_ref().unwrap()["fleet-07"].lanes.lanes[0].active,
        1
    );
    assert_matches_full(&store, &baseline, &pass);
}

unsafe extern "C" fn trace_item_reads(
    _: u32,
    context: *mut c_void,
    stmt: *mut c_void,
    _: *mut c_void,
) -> i32 {
    let stmt = stmt.cast();
    let sql = CStr::from_ptr(ffi::sqlite3_sql(stmt)).to_string_lossy();
    if sql.contains("FROM board_item") {
        let expanded = ffi::sqlite3_expanded_sql(stmt);
        if !expanded.is_null() {
            (*context.cast::<Vec<String>>())
                .push(CStr::from_ptr(expanded).to_string_lossy().into_owned());
            ffi::sqlite3_free(expanded.cast());
        }
    }
    0
}

#[test]
fn fleet_board_reuse_matches_full_across_wait_visibility_and_incarnation_changes() {
    let store = fixture();
    store.with_board_write_for_test(|c| c.execute_batch(
        "INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,question,asked_at)
            VALUES('ask_root','user','fleet-00','Decide',1);
         WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<20)
         INSERT INTO board_lane(agent,id,title,status,rev,position,updated_at,last_seq)
             SELECT 'fleet-00','lane-'||i,'Other','active',1,i,i+1,1 FROM n;
         INSERT INTO board_lane(agent,id,title,status,rev,position,updated_at,last_seq,retired_at)
             VALUES('fleet-00','history','History','closed',1,21,30,1,30);
         INSERT INTO board_item(agent,id,lane_id,position,text,state,changed_at,wait_ref,wait_on,wait_since)
             VALUES ('fleet-00','chain','base',1,'Chain','blocked',1,'item:fleet-00/root','waiting',1),
                    ('fleet-00','root','history',0,'Root','blocked',1,'ask:ask_root','user',1);
         INSERT INTO board_item(agent,id,lane_id,position,text,state,changed_at,retired_at)
             VALUES('fleet-00','retired','base',2,'Retired','done',1,2);",
    )).unwrap();
    let full = || store.read_fleet_status(&board_group(), None).unwrap();
    let baseline = full();
    let lanes = &baseline.boards.as_ref().unwrap()["fleet-00"].lanes;
    assert!(lanes.truncated);
    assert_eq!(lanes.lanes.len(), 20);
    assert_eq!(
        lanes.lanes[0].lane_id, "base",
        "the oldest lane sorts first while on user"
    );
    assert_eq!(
        (
            lanes.lanes[0].pending,
            lanes.lanes[0].blocked,
            lanes.lanes[0].done,
            lanes.lanes[0].on_user
        ),
        (1, 1, 0, 1)
    );
    assert!(!lanes.lanes.iter().any(|lane| lane.lane_id == "history"));

    // The full path also uses the narrow projection, including the chain lookup.
    let path = store
        .with_read(|c| Ok(c.path().unwrap().to_owned()))
        .unwrap();
    let mut c = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    c.authorizer(Some(|ctx: rusqlite::hooks::AuthContext<'_>| {
        use rusqlite::hooks::{AuthAction::Read, Authorization::*};
        match ctx.action {
            Read {
                table_name: "board_item",
                column_name,
            } if !matches!(
                column_name,
                "agent" | "lane_id" | "id" | "retired_at" | "state" | "wait_ref" | "wait_on"
            ) =>
            {
                Deny
            }
            _ => Allow,
        }
    }))
    .unwrap();
    let tx = c.unchecked_transaction().unwrap();
    let narrow = fleet_status_in(
        &tx,
        store.fleet_status_cut(),
        &board_group(),
        None,
        None,
        &store,
    )
    .unwrap();
    assert_eq!(narrow.boards, baseline.boards);

    // Simulate a board-local wake that reads a snapshot after a non-local
    // commit: global inputs must invalidate reuse even on that path.
    let incremental = |prior: &FleetRead| {
        let pass = store
            .read_fleet_status_with_board_reuse(
                &board_group(),
                Some(&prior.agents),
                prior.board_stamp.as_deref(),
            )
            .unwrap();
        assert_matches_full(&store, prior, &pass);
        pass
    };
    store
        .set_ask_keep_for_later("ask_root", KeepForLaterChange::Keep(None), 2)
        .unwrap();
    let kept = incremental(&baseline);
    assert!(kept.reused_boards.is_empty());
    assert!(!kept.boards.as_ref().unwrap()["fleet-00"]
        .lanes
        .lanes
        .iter()
        .any(|lane| lane.lane_id == "base"));
    store
        .set_ask_keep_for_later("ask_root", KeepForLaterChange::Clear, 3)
        .unwrap();
    let unkept = incremental(&kept);
    assert_eq!(unkept.boards, baseline.boards);

    // Visibility changes while the roster's displayed harness and session stay the same.
    store.with_board_write_for_test(|c| c.execute_batch(
        "INSERT INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES('remote','remote','never_paired');
         UPDATE agent SET residence_machine_id='remote' WHERE agent_id='fleet-00';",
    )).unwrap();
    let moved = incremental(&unkept);
    assert_eq!(moved.agents, unkept.agents);
    assert!(moved.reused_boards.is_empty());
    assert_eq!(moved.boards, kept.boards);

    store
        .with_board_write_for_test(|c| {
            c.execute(
                "UPDATE board_generation_state SET incarnation='replacement' WHERE singleton=1",
                [],
            )
        })
        .unwrap();
    let replaced = incremental(&moved);
    assert!(replaced.reused_boards.is_empty());
    assert_eq!(replaced.boards, moved.boards);
}

#[test]
fn fleet_status_board_lanes_seek_live_native_records() {
    let scratch = ScratchDir::new("fleet-board-lane-plan");
    let database = scratch.path().join("store.db");
    drop(
        crate::open_migrated_for_tests(&crate::dev_descriptor(
            "fleet-board-lane-plan",
            database.to_string_lossy(),
        ))
        .unwrap(),
    );
    let c = Connection::open(database).unwrap();
    c.execute_batch(
        "INSERT INTO board(agent) VALUES ('big');
         WITH RECURSIVE history(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM history WHERE n<2000)
         INSERT INTO board_lane(agent,id,title,status,rev,position,updated_at,last_seq,retired_at)
         SELECT 'big','retired-'||n,'Old','',1,n,n,n,n FROM history;
         INSERT INTO board_lane(agent,id,title,status,rev,position,updated_at,last_seq)
         VALUES ('big','current','Current','',1,0,2001,2001);
         INSERT INTO board_item(agent,id,lane_id,position,text,state,changed_at)
         VALUES ('big','item','current',0,'Ship it','pending',2001);",
    )
    .unwrap();
    let sql = board_records::LIVE_LANES_SQL;
    let plan = c
        .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
        .unwrap()
        .query_map(["big"], |r| r.get::<_, String>(3))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert!(
        plan.iter()
            .any(|line| line.contains("board_live_lane_position (agent=?)")),
        "{plan:?}"
    );
    let lanes = board_lanes_in(&c, "big", &OnUserWaits::load(&c).unwrap(), false).unwrap();
    assert!(!lanes.truncated);
    assert_eq!(lanes.lanes.len(), 1);
    assert_eq!(lanes.lanes[0].lane_id, "current");
    assert_eq!(lanes.lanes[0].pending, 1);
    let mut statement = c.prepare(sql).unwrap();
    assert!(statement.exists(["big"]).unwrap());
    assert!(statement.get_status(rusqlite::StatementStatus::VmStep) < 500);
}

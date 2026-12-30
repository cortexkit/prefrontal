use super::*;
use crate::{dev_descriptor, open_migrated_for_tests, ScratchDir};

mod sidekick;
mod terminal_notices;
mod wait_thresholds;

const TASK: &str = "bg_dispatch_000000000000000000000001";
const ITEM: &str = "wi:ct_00000000-0000-4000-8000-000000000001:1:s1";
const OWNER: &str = "agent_0000000000000001";
const CREATED: i64 = 1_800_000_000_000;
const STARTED: i64 = 1_800_000_010_000;
const TOOL: i64 = 1_800_000_730_000;
const ENDED: i64 = 1_800_000_880_000;
const OBSERVED: i64 = 1_800_009_600_000;

fn fixture() -> (ScratchDir, AlfonsoCoreStore) {
    let dir = ScratchDir::new("owned-execution-stall");
    let store = open_migrated_for_tests(&dev_descriptor(
        "owned-stall",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    store.with_board_write_for_test(|c| {
        c.execute("INSERT OR IGNORE INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES('stall-local','local','local')",[])?;
        let machine:String=c.query_row("SELECT machine_id FROM machine_binding WHERE binding_kind='local' LIMIT 1",[],|r|r.get(0))?;
        c.execute("INSERT INTO agent(agent_id, name, tag, role, project_id, residence_machine_id, residence_harness, residence_address_json, residence_epoch, residence_state, created_at_ms, updated_at_ms)
            VALUES(?1,?1,'fixture','head',?1,?2,'opencode','{\"server\":\"server\",\"session\":\"head\",\"version\":1}',0,'live',100,100)",params![OWNER,machine])?;
        Ok(())
    }).unwrap();
    (dir, store)
}

// A campaign slice still reads running after its last run was interrupted and
// three sends queued behind it. Requests and prompts are not movement facts.
fn specimen(store: &AlfonsoCoreStore) {
    store.with_board_write_for_test(|c| {
        let run=json!({"active_run_id":null,"latest_run_id":"run-sid-Example000000000000001",
            "ended_run":{"runId":"run-sid-Example000000000000001","state":"interrupted","sinceMs":ENDED,
                "heldSinceMs":1800001120000_i64,"holdReason":"pending delivery"},
            "queued_send_ids":["broca-interrupt-resume-bg_dispatch_000000000000000000000001-run-sid-Example000000000000001",
                "work-prompt-ses_Example0000000000000000006-toolu_Example00000000000000004",
                "work-prompt-ses_Example0000000000000000006-toolu_Example00000000000000005"],
            "queued_submission_ids":["sub-run-sid-Example00000000000002","sub-run-sid-Example00000000000003","sub-run-sid-Example000000000000004"]});
        c.execute("INSERT INTO manager_task(background_task_id,session_id,parent_session_id,agent,substrate,task_state,status_snapshot,first_started_at,started_at,time_created,time_updated,substrate_run_json,progress_json)
            VALUES(?1,?1,'head','mason','broca','running','running',?2,?2,?3,?4,?5,'{\"brocaStall\":{\"notified\":true},\"idleWait\":{\"notices\":1}}')",
            params![TASK,STARTED,CREATED,OBSERVED,run.to_string()])?;
        c.execute("INSERT INTO work_items(id,type,title,status,created_by,created_at,updated_at) VALUES(?1,'task','s00-record','in_progress','head',?2,?2)",params![ITEM,CREATED])?;
        c.execute("INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at) VALUES('wex_0000000000000001',?1,?2,?3)",params![ITEM,TASK,CREATED])?;
        c.execute("INSERT INTO manager_task_run_heartbeat(background_task_id,active_run_id,active_at,last_active_status_at,last_control_event_at,time_updated)
            VALUES(?1,'run-sid-Example000000000000001',1800000780000,1800000780000,1800000790000,1800000790000)",[TASK])?;
        c.execute("INSERT INTO worker_tool_call(session_id,call_key,tool,request_id,admitted_at_ms) VALUES(?1,'tool-1','sidekick','research',?2)",params![TASK,TOOL])?;
        c.execute("INSERT INTO owned_execution_runner(session_id,run_id,state,ended_at_ms,moved_at_ms,movement)
            VALUES(?1,'run-sid-Example000000000000001','interrupted',?2,?3,'run_started')",params![TASK,ENDED,STARTED])?;
        c.execute("INSERT INTO owned_execution_seen_run VALUES(?1,'run-sid-Example000000000000001')",[TASK])?;
        c.execute("INSERT INTO owned_execution_pending_send(session_id,send_id,queued_at_ms)
            SELECT ?1,value,?3 FROM json_each(?2,'$.queued_send_ids')",params![TASK,run.to_string(),ENDED])?;
        Ok(())
    }).unwrap();
}

#[test]
fn accepted_broca_submission_replaces_idle_stall_with_pending_delivery() {
    let (_dir, store) = fixture();
    specimen(&store);
    store.with_conn(|c| {
        c.execute("DELETE FROM owned_execution_pending_send", [])?;
        c.execute("UPDATE owned_execution_runner SET state='completed',run_id='resumed'", [])?;
        c.execute("UPDATE manager_task SET progress_json=NULL,substrate_run_json='{}' WHERE background_task_id=?1", [TASK])?;
        Ok(())
    }).unwrap();
    assert_eq!(store.scan_owned_execution_stalls(OBSERVED).unwrap(), 1);
    assert_eq!(
        store
            .owned_task_stall(TASK, OBSERVED)
            .unwrap()
            .unwrap()
            .reason,
        "idle_without_declaration"
    );

    let set_report = |started, validation| {
        let raw = json!({"latest_run_id":"resumed","mason_submissions":{"resumed":{
            "run_id":"resumed", "started_at":started, "snapshotted_at":ENDED,
            "report":{"mode":"submit_tool", "enforcement":"enforced", "validation":validation,
                      "value":{"status":"completed", "commit_sha":""}}
        }}});
        store
            .set_task_run_value(TASK, raw.clone(), OBSERVED)
            .unwrap();
        raw
    };
    set_report(STARTED - 1, "passed");
    assert!(store.owned_task_stall(TASK, OBSERVED).unwrap().is_some());
    set_report(STARTED, "failed");
    assert!(store.owned_task_stall(TASK, OBSERVED).unwrap().is_some());
    let accepted = set_report(STARTED, "passed");
    assert_eq!(
        store
            .owned_task_stall(TASK, OBSERVED)
            .unwrap()
            .unwrap()
            .reason,
        ACCEPTED_SUBMISSION_PENDING
    );
    assert_eq!(store.scan_owned_execution_stalls(OBSERVED).unwrap(), 1);
    assert_eq!(
        store
            .owned_execution_stalls_for_ids(&[TASK.to_owned()])
            .unwrap()
            .get(TASK),
        Some(&Stall {
            since_ms: ENDED + ENDED_MS,
            reason: ACCEPTED_SUBMISSION_PENDING.to_owned(),
        })
    );

    let flag = || {
        store.with_read(|c| c.query_row(
        "SELECT accepted_submission_run_id FROM manager_task_mason_recovery WHERE background_task_id=?1",
        [TASK], |r| r.get::<_,Option<String>>(0),
    )).unwrap()
    };
    store
        .record_owned_run_start(TASK, "resumed", OBSERVED + REPEAT_MS + 1)
        .unwrap();
    assert_eq!(
        flag().as_deref(),
        Some("resumed"),
        "a late start for the same run cannot erase the submission"
    );
    let mut next = accepted.clone();
    next["latest_run_id"] = json!("next");
    store
        .set_task_run_value_if_changed(TASK, accepted, next, OBSERVED + REPEAT_MS + 2)
        .unwrap();
    assert_eq!(
        flag(),
        None,
        "a new runner turn installed by an observation-only write starts without a submission"
    );

    set_report(STARTED, "failed");
    set_report(STARTED, "passed");
    assert_eq!(flag().as_deref(), Some("resumed"));
    store
        .record_owned_run_start(TASK, "next", OBSERVED + REPEAT_MS + 3)
        .unwrap();
    assert_eq!(
        flag(),
        None,
        "a new run start clears the prior submission before a status poll"
    );
}

#[test]
fn board_deadline_snapshot_tracks_movement_without_rewriting_unchanged_rows() {
    use prefrontal_core::rooms::{BoardLaneElement, BoardUpdateInput, RoomIdentity};
    let (_dir, store) = fixture();
    specimen(&store);
    let owner = RoomIdentity::new("opencode", "head");
    let update = store.board_owner_update(&owner, &BoardUpdateInput {
        ops: vec![json!({"op":"lane","lane":{"title":"Work due","status":"open","items":[{"text":"Wait on work","state":"blocked","wait":{"ref":format!("work:{ITEM}")}}]}})],
        now: Some(OBSERVED),
    }).unwrap();
    assert_eq!(update.refused_count, 0, "{update:?}");
    let board_due = || {
        let (_, state) = store
            .board_agent_state_with_change_seq(OWNER, OBSERVED)
            .unwrap();
        let BoardLaneElement::Lane(lane) = &state.lane_blocks[0] else {
            panic!("lane")
        };
        lane.items[0].eta_ms
    };
    store
        .with_conn(|c| {
            c.execute("DELETE FROM owned_execution_pending_send", [])?;
            c.execute(
                "UPDATE owned_execution_runner SET state='running',ended_at_ms=NULL,moved_at_ms=?1",
                [OBSERVED],
            )?;
            Ok(())
        })
        .unwrap();
    let due = || {
        store.with_read(|c| c.query_row("SELECT due_at_ms FROM owned_execution_deadline WHERE kind='task' AND execution_id=?1", [TASK], |r| r.get::<_,i64>(0)).optional()).unwrap()
    };
    assert_eq!(due(), None);
    assert_eq!(board_due(), None);
    assert_eq!(store.scan_owned_execution_stalls(OBSERVED).unwrap(), 0);
    assert_eq!(due(), Some(OBSERVED + QUIET_MS));
    assert_eq!(board_due(), Some(OBSERVED + QUIET_MS));
    let unchanged = store
        .prepare_owned_execution_stall_scan(OBSERVED + 1)
        .unwrap();
    assert!(unchanged.changes.is_empty());
    assert!(unchanged.deadlines.is_empty());
    assert!(unchanged.deadline_moves.is_empty());
    store
        .record_owned_execution_movement("task", TASK, OBSERVED + 60_000, "commit")
        .unwrap();
    assert_eq!(
        store
            .scan_owned_execution_stalls(OBSERVED + 60_000)
            .unwrap(),
        0
    );
    assert_eq!(due(), Some(OBSERVED + 60_000 + QUIET_MS));
    assert_eq!(board_due(), Some(OBSERVED + 60_000 + QUIET_MS));
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "UPDATE manager_task SET finalized_at=?2 WHERE background_task_id=?1",
                params![TASK, OBSERVED + 60_001],
            )
            .map(|_| ())
        })
        .unwrap();
    store
        .scan_owned_execution_stalls(OBSERVED + 60_001)
        .unwrap();
    assert_eq!(due(), None);
    assert_eq!(board_due(), None);
}

#[test]
fn moving_worker_deadlines_share_one_writer_and_board_invalidation() {
    // Under a stopped clock, a change takes the next number.
    std::mem::forget(crate::InjectedClock::set(crate::now_ms()));
    use prefrontal_core::rooms::{BoardUpdateInput, RoomIdentity};

    const WORKERS: i64 = 18;
    let (_dir, store) = fixture();
    store.with_board_write_for_test(|c| {
        for i in 0..WORKERS {
            let task = format!("bg_moving_{i:02}");
            let item = format!("wi_moving_{i:02}");
            let run = format!("run-moving-{i:02}");
            c.execute(
                "INSERT INTO manager_task(background_task_id,session_id,parent_session_id,agent,substrate,task_state,status_snapshot,time_created,time_updated)
                 VALUES(?1,?1,'head','mason','broca','running','running',?2,?2)", params![task, OBSERVED])?;
            c.execute(
                "INSERT INTO work_items(id,type,title,status,created_by,created_at,updated_at)
                 VALUES(?1,'task','moving','in_progress','head',?2,?2)", params![item, OBSERVED])?;
            c.execute("INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at)
                       VALUES(?1,?2,?3,?4)", params![format!("wex_moving_{i:02}"), item, task, OBSERVED])?;
            c.execute("INSERT INTO owned_execution_runner(session_id,run_id,state,moved_at_ms,movement)
                       VALUES(?1,?2,'running',?3,'run_started')", params![task, run, OBSERVED])?;
        }
        Ok(())
    }).unwrap();
    let update = store.board_owner_update(&RoomIdentity::new("opencode", "head"), &BoardUpdateInput {
        ops: vec![json!({"op":"lane","lane":{"title":"Work due","status":"open","items":[
            {"text":"First worker","state":"blocked","wait":{"ref":"work:wi_moving_00"}},
            {"text":"Second worker","state":"blocked","wait":{"ref":"work:wi_moving_01"}}
        ]}})],
        now: Some(OBSERVED),
    }).unwrap();
    assert_eq!(update.refused_count, 0, "{update:?}");
    assert_eq!(store.scan_owned_execution_stalls(OBSERVED).unwrap(), 0);

    let moved_at = OBSERVED + 55_000;
    store.with_board_write_for_test(|c| {
        for i in 0..WORKERS {
            c.execute("UPDATE owned_execution_runner SET moved_at_ms=?2,movement='runner_step' WHERE session_id=?1",
                params![format!("bg_moving_{i:02}"), moved_at + i])?;
        }
        Ok(())
    }).unwrap();
    let (seq, _) = store.board_change_snapshot().unwrap();
    // Under a stopped clock, a change takes the next number.
    std::mem::forget(crate::InjectedClock::set(seq));
    let writers = store.writer_access_call_count();
    assert_eq!(
        store
            .scan_owned_execution_stalls(OBSERVED + 60_000)
            .unwrap(),
        0
    );
    assert_eq!(store.writer_access_call_count() - writers, 1);
    let (after, stamps) = store.board_change_snapshot().unwrap();
    assert_eq!(after, seq + 1);
    assert_eq!(stamps.get(OWNER), Some(&after));

    let deadlines = store.with_read(|c| {
        c.prepare("SELECT execution_id,due_at_ms FROM owned_execution_deadline WHERE kind='task' ORDER BY execution_id")?
            .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()
    }).unwrap();
    let expected = (0..WORKERS)
        .map(|i| (format!("bg_moving_{i:02}"), moved_at + i + QUIET_MS))
        .collect::<Vec<_>>();
    assert_eq!(deadlines, expected);
}

#[test]
fn board_deadline_snapshot_removes_suppressed_and_unowned_work() {
    let (_dir, store) = fixture();
    specimen(&store);
    store.scan_owned_execution_stalls(OBSERVED).unwrap();
    let count = || {
        store
            .with_read(|c| {
                c.query_row("SELECT count(*) FROM owned_execution_deadline", [], |r| {
                    r.get::<_, i64>(0)
                })
            })
            .unwrap()
    };
    assert_eq!(count(), 1);
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE manager_task SET progress_json=?2 WHERE background_task_id=?1",
                params![
                    TASK,
                    json!({"brocaStall":{"since":OBSERVED,"notified":true}}).to_string()
                ],
            )
            .map(|_| ())
        })
        .unwrap();
    store.scan_owned_execution_stalls(OBSERVED + 1).unwrap();
    assert_eq!(count(), 0);
    store
        .with_conn(|c| {
            c.execute(
                "INSERT INTO owned_execution_deadline VALUES('consult','gone',1)",
                [],
            )
            .map(|_| ())
        })
        .unwrap();
    store.scan_owned_execution_stalls(OBSERVED + 2).unwrap();
    assert_eq!(count(), 0);
}

fn finish_pending_waits(store: &AlfonsoCoreStore, at: i64) {
    // A healthy resumed run has consumed its queued inputs and received the
    // earlier tool result. Keep completed waits out of the fixture's active-run
    // threshold checks.
    store.with_conn(|c| {
        c.execute("DELETE FROM owned_execution_pending_send WHERE session_id=?1",[TASK])?;
        c.execute("UPDATE worker_tool_call SET settled_at_ms=?2 WHERE session_id=?1 AND settled_at_ms IS NULL",params![TASK,at])?;
        Ok(())
    }).unwrap();
}

/// The head has got every notice so far.
fn heard(store: &AlfonsoCoreStore) {
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE inbox_item SET state='landed',landing_kind='body',terminal_at_ms=created_at_ms
                 WHERE family=?1 AND state='pending'",
                [FAMILY],
            )
        })
        .unwrap();
}

fn notices(store: &AlfonsoCoreStore) -> Vec<crate::inbox::InboxItem> {
    store
        .with_read(|c| {
            let ids = c
                .prepare("SELECT item_id FROM inbox_item WHERE family=?1 ORDER BY insert_seq")?
                .query_map([FAMILY], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(ids)
        })
        .unwrap()
        .iter()
        .map(|id| store.inbox_get(id).unwrap().unwrap())
        .collect()
}

#[test]
fn specimen_alerts_once_repeats_hourly_and_recovers_once_across_restart() {
    let (dir, store) = fixture();
    specimen(&store);
    assert_eq!(
        store.owned_task_stall(TASK, ENDED + ENDED_MS - 1).unwrap(),
        None
    );
    let stall = store
        .owned_task_stall(TASK, ENDED + ENDED_MS)
        .unwrap()
        .unwrap();
    assert_eq!(
        stall,
        Stall {
            since_ms: ENDED + ENDED_MS,
            reason: "queued_send_not_admitted".into()
        }
    );
    assert_eq!(store.scan_owned_execution_stalls(OBSERVED).unwrap(), 1);
    assert_eq!(store.scan_owned_execution_stalls(OBSERVED + 1).unwrap(), 0);
    let first = notices(&store);
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].target, InboxTarget::Head(OWNER.into()));
    assert!(first[0].passes_dnd(crate::inbox::DndHold::AgentSelf));
    let facts = &first[0].source["owned_execution"];
    assert_eq!(facts["work_item_id"], ITEM);
    assert_eq!(facts["execution_id"], TASK);
    assert_eq!(facts["last_movement"]["at_ms"], TOOL);
    assert_eq!(facts["runner_last_run_state"], "interrupted");
    assert_eq!(facts["queued_unadmitted"].as_array().unwrap().len(), 3);
    drop(store);
    let store = AlfonsoCoreStore::open(&dev_descriptor(
        "owned-stall",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    assert_eq!(
        store
            .scan_owned_execution_stalls(OBSERVED + REPEAT_MS - 1)
            .unwrap(),
        0
    );
    assert_eq!(
        store
            .scan_owned_execution_stalls(OBSERVED + REPEAT_MS)
            .unwrap(),
        1
    );
    heard(&store);
    let resumed = OBSERVED + REPEAT_MS + 1;
    finish_pending_waits(&store, resumed);
    store
        .record_owned_run_start(TASK, "run-new", resumed)
        .unwrap();
    assert_eq!(store.scan_owned_execution_stalls(resumed).unwrap(), 1);
    assert_eq!(store.scan_owned_execution_stalls(resumed + 1).unwrap(), 0);
    assert_eq!(notices(&store).len(), 3);
    assert_eq!(notices(&store)[2].source["moving_again"], true);
    assert!(store.owned_task_stall(TASK, resumed).unwrap().is_none());
    drop(store);
    let store = AlfonsoCoreStore::open(&dev_descriptor(
        "owned-stall",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    assert_eq!(store.scan_owned_execution_stalls(resumed + 2).unwrap(), 0);
}

#[test]
fn queued_unadmitted_sends_and_running_polls_are_not_movement() {
    let (_dir, store) = fixture();
    specimen(&store);
    store.with_conn(|c| {
        c.execute("UPDATE manager_task SET time_updated=?2,started_at=?2 WHERE background_task_id=?1",params![TASK,OBSERVED])?;
        c.execute("UPDATE manager_task_run_heartbeat SET last_active_status_at=?2,time_updated=?2 WHERE background_task_id=?1",params![TASK,OBSERVED])?;
        Ok(())
    }).unwrap();
    store
        .record_owned_send_receipt(TASK, "still-queued", true)
        .unwrap();
    store
        .record_owned_send_refusal(
            TASK,
            "still-queued",
            &json!({"class":"transient","code":"account_selection_refused"}),
        )
        .unwrap();
    assert_eq!(store.scan_owned_execution_stalls(OBSERVED).unwrap(), 1);
    let alert = notices(&store).pop().unwrap();
    let facts = &alert.source["owned_execution"];
    assert_eq!(facts["last_movement"]["at_ms"], TOOL);
    let refused = facts["queued_unadmitted"]
        .as_array()
        .unwrap()
        .iter()
        .find(|send| send["send_id"] == "still-queued")
        .unwrap();
    assert_eq!(refused["refusal"]["code"], "account_selection_refused");
    assert_eq!(refused["refusal"]["class"], "transient");
}

#[test]
fn steady_tool_calls_never_alert_even_with_a_stale_running_record() {
    let (_dir, store) = fixture();
    specimen(&store);
    finish_pending_waits(&store, TOOL + 1);
    store
        .record_owned_run_start(TASK, "steady-run", TOOL + 1)
        .unwrap();
    for n in 1..=30 {
        let at = TOOL + n * 60_000;
        store.with_conn(|c| {
            c.execute("INSERT INTO worker_tool_call(session_id,call_key,tool,request_id,admitted_at_ms,settled_at_ms) VALUES(?1,?2,'read',?2,?3,?3)",params![TASK,format!("call-{n}"),at])?;
            Ok(())
        }).unwrap();
        assert_eq!(store.scan_owned_execution_stalls(at).unwrap(), 0);
    }
    assert!(notices(&store).is_empty());
}

#[test]
fn active_run_status_polls_do_not_move_but_real_steps_do() {
    let (_dir, store) = fixture();
    specimen(&store);
    finish_pending_waits(&store, TOOL + 1);
    store
        .record_owned_run_start(TASK, "new-active", TOOL + 1)
        .unwrap();
    store
        .observe_owned_runner(
            TASK,
            "new-active",
            "active",
            Some(TOOL + 60_001),
            TOOL + 60_001,
        )
        .unwrap();
    store
        .observe_owned_runner(TASK, "new-active", "active", Some(TOOL + 60_001), OBSERVED)
        .unwrap();
    let boundary = TOOL + 60_001 + QUIET_MS;
    assert!(store
        .owned_task_stall(TASK, boundary - 1)
        .unwrap()
        .is_none());
    assert_eq!(
        store
            .owned_task_stall(TASK, boundary)
            .unwrap()
            .unwrap()
            .reason,
        "no_movement"
    );
    store
        .record_owned_run_start(TASK, "new-active", OBSERVED)
        .unwrap();
    assert_eq!(
        store.scan_owned_execution_stalls(OBSERVED).unwrap(),
        1,
        "replayed admission cannot renew a run"
    );
    heard(&store);
    store
        .observe_owned_runner(
            TASK,
            "new-active",
            "active",
            Some(OBSERVED + 1),
            OBSERVED + 1,
        )
        .unwrap();
    assert_eq!(store.scan_owned_execution_stalls(OBSERVED + 1).unwrap(), 1);
    assert_eq!(notices(&store).last().unwrap().source["moving_again"], true);
}

#[test]
fn stale_run_reply_cannot_replace_a_newly_started_run() {
    let (_dir, store) = fixture();
    specimen(&store);
    store.record_owned_run_start(TASK, "run-old", TOOL).unwrap();
    store
        .observe_owned_runner(TASK, "run-old", "interrupted", None, ENDED)
        .unwrap();
    finish_pending_waits(&store, OBSERVED);
    store
        .record_owned_run_start(TASK, "run-new", OBSERVED)
        .unwrap();
    store
        .observe_owned_runner(TASK, "run-old", "error", None, OBSERVED + 1)
        .unwrap();
    store
        .record_owned_run_start(TASK, "run-old", OBSERVED + 2)
        .unwrap();
    assert!(store
        .owned_task_stall(TASK, OBSERVED + ENDED_MS)
        .unwrap()
        .is_none());
    assert!(store
        .owned_task_stall(TASK, OBSERVED + QUIET_MS)
        .unwrap()
        .is_some());
}

/// A notice is held while the worker waits for a result of its own, so a stall can
/// end before the head has heard of it.
#[test]
fn a_stall_that_the_head_never_heard_of_ends_without_a_notice() {
    let (_dir, store) = fixture();
    specimen(&store);
    assert_eq!(store.scan_owned_execution_stalls(OBSERVED).unwrap(), 1);
    let again = OBSERVED + REPEAT_MS;
    assert_eq!(store.scan_owned_execution_stalls(again).unwrap(), 1);
    finish_pending_waits(&store, again + 1);
    store
        .record_owned_run_start(TASK, "resumed", again + 1)
        .unwrap();
    assert_eq!(store.scan_owned_execution_stalls(again + 1).unwrap(), 0);
    let notices = notices(&store);
    assert_eq!(notices.len(), 2);
    for notice in notices {
        assert_eq!(notice.retired_reason.as_deref(), Some("obsolete"));
    }
    assert!(store.owned_task_stall(TASK, again + 1).unwrap().is_none());
}

#[test]
fn declaration_is_movement_for_a_live_worker() {
    let (_dir, store) = fixture();
    specimen(&store);
    finish_pending_waits(&store, TOOL + 1);
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE owned_execution_runner SET state='idle' WHERE session_id=?1",
                [TASK],
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(store.scan_owned_execution_stalls(OBSERVED).unwrap(), 1);
    assert_eq!(
        notices(&store)[0].source["owned_execution"]["reason"],
        "idle_without_declaration"
    );
    heard(&store);
    store.with_conn(|c| {
        c.execute("INSERT INTO manager_task_result(background_task_id,declaration_ordinal,result_text,snapshotted_at,source_session_id)
            VALUES(?1,1,'declaration',?2,?1)",params![TASK,OBSERVED+1])?;
        Ok(())
    }).unwrap();
    assert_eq!(store.scan_owned_execution_stalls(OBSERVED + 1).unwrap(), 1);
    assert_eq!(notices(&store)[1].source["moving_again"], true);
    assert_eq!(
        notices(&store)[1].source["owned_execution"]["last_movement"]["kind"],
        "declaration"
    );
    assert_eq!(
        store
            .scan_owned_execution_stalls(OBSERVED + REPEAT_MS)
            .unwrap(),
        0
    );
}

#[test]
fn latest_sidekick_run_state_is_not_an_older_readers_terminal_state() {
    let (_dir, store) = fixture();
    store
        .record_agent_sidekick_request("sk_readers", OWNER, "fixture", None, "brief", CREATED)
        .unwrap();
    store.with_conn(|c| {
        for (position,session) in [(1,"reader-old"),(2,"reader-new")] {
            c.execute("INSERT INTO agent_sidekick_task_session(request_id,session_id,task_position,model_json)
                VALUES('sk_readers',?1,?2,'{}')",params![session,position])?;
        }
        Ok(())
    }).unwrap();
    store
        .record_owned_run_start("reader-old", "old-run", CREATED)
        .unwrap();
    store
        .observe_owned_runner("reader-old", "old-run", "interrupted", None, CREATED + 1)
        .unwrap();
    store
        .record_owned_run_start("reader-new", "new-run", CREATED + 2)
        .unwrap();
    assert_eq!(
        store
            .scan_owned_execution_stalls(CREATED + ENDED_MS + 2)
            .unwrap(),
        0
    );
    store
        .observe_owned_runner("reader-new", "new-run", "error", None, CREATED + 3)
        .unwrap();
    assert_eq!(
        store
            .scan_owned_execution_stalls(CREATED + ENDED_MS + 3)
            .unwrap(),
        1
    );
    let n = notices(&store).pop().unwrap();
    assert_eq!(
        n.source["owned_execution"]["runner_last_run_state"],
        "error"
    );
}

#[test]
fn one_hundred_events_in_one_minute_write_one_movement_row() {
    let (_dir, store) = fixture();
    store
        .with_conn(|c| {
            let before = c.total_changes();
            for n in 0..100 {
                record_movement(
                    c,
                    "session",
                    "event-stream",
                    OBSERVED + n * 500,
                    "tool_call",
                )?;
            }
            assert_eq!(c.total_changes() - before, 1);
            record_movement(
                c,
                "session",
                "event-stream",
                OBSERVED + 60_000,
                "runner_progress",
            )?;
            assert_eq!(c.total_changes() - before, 2);
            record_movement(c, "session", "event-stream", OBSERVED + 60_001, "commit")?;
            assert_eq!(c.total_changes() - before, 3, "commits remain unthrottled");
            record_movement(
                c,
                "session",
                "event-stream",
                OBSERVED + 60_002,
                "tool_result",
            )?;
            assert_eq!(c.total_changes() - before, 4, "results remain unthrottled");
            Ok(())
        })
        .unwrap();
}

#[test]
fn unchanged_runner_polls_do_not_write_and_state_changes_bypass_throttle() {
    let (_dir, store) = fixture();
    store
        .observe_owned_runner("reader", "run", "active", Some(OBSERVED), OBSERVED)
        .unwrap();
    let before = store.with_conn(|c| Ok(c.total_changes())).unwrap();
    let writers = store.writer_access_call_count();
    for n in 1..100 {
        store
            .observe_owned_runner(
                "reader",
                "run",
                "active",
                Some(OBSERVED + n * 500),
                OBSERVED + n * 500,
            )
            .unwrap();
    }
    assert_eq!(store.writer_access_call_count(), writers);
    assert_eq!(store.with_conn(|c| Ok(c.total_changes())).unwrap(), before);
    store
        .observe_owned_runner("reader", "run", "error", None, OBSERVED + 50_000)
        .unwrap();
    assert_eq!(
        store.with_conn(|c| Ok(c.total_changes())).unwrap(),
        before + 1
    );
    store
        .record_owned_run_start("reader", "next-run", OBSERVED + 50_001)
        .unwrap();
    let state = store
        .with_read(|c| {
            c.query_row(
                "SELECT run_id,state FROM owned_execution_runner WHERE session_id='reader'",
                [],
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
            )
        })
        .unwrap();
    assert_eq!(state, ("next-run".into(), "active".into()));
}

#[test]
fn runner_baseline_discovery_never_uses_the_writer() {
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
    let (_dir, store) = fixture();
    store
        .with_conn_mut(|c| {
            c.authorizer(Some(|ctx: AuthContext<'_>| match ctx.action {
                AuthAction::Read {
                    table_name: "manager_task",
                    column_name: "first_started_at" | "time_created",
                }
                | AuthAction::Read {
                    table_name: "llm_attempt",
                    ..
                }
                | AuthAction::Read {
                    table_name: "agent_sidekick_work",
                    ..
                } => Authorization::Deny,
                _ => Authorization::Allow,
            }))?;
            Ok(())
        })
        .unwrap();
    let result = store.observe_owned_runner("baseline-reader", "run", "active", None, OBSERVED);
    store
        .with_conn_mut(|c| {
            c.authorizer(None::<fn(AuthContext<'_>) -> Authorization>)?;
            Ok(())
        })
        .unwrap();
    result.unwrap();
}

#[test]
fn optimistic_scan_rechecks_session_movement_and_notice_cadence() {
    let (_dir, store) = fixture();
    specimen(&store);
    let scan = store.prepare_owned_execution_stall_scan(OBSERVED).unwrap();
    assert_eq!(scan.changes.len(), 1);
    finish_pending_waits(&store, OBSERVED + 1);
    store
        .record_owned_run_start(TASK, "resumed-race", OBSERVED + 1)
        .unwrap();
    store
        .record_owned_execution_movement("session", TASK, OBSERVED + 1, "runner_progress")
        .unwrap();
    assert_eq!(
        store
            .finish_owned_execution_stall_scan(scan, OBSERVED + 1)
            .unwrap(),
        0
    );
    assert!(notices(&store).is_empty());
    let stalled_again = OBSERVED + QUIET_MS + 1;
    assert_eq!(store.scan_owned_execution_stalls(stalled_again).unwrap(), 1);
    let repeat_at = stalled_again + REPEAT_MS;
    let stale_repeat = store.prepare_owned_execution_stall_scan(repeat_at).unwrap();
    assert_eq!(store.scan_owned_execution_stalls(repeat_at).unwrap(), 1);
    assert_eq!(
        store
            .finish_owned_execution_stall_scan(stale_repeat, repeat_at)
            .unwrap(),
        0
    );
    assert_eq!(notices(&store).len(), 2);
}

#[test]
fn scan_task_exclusions_cover_candidates_and_final_rechecks() {
    let (_dir, store) = fixture();
    specimen(&store);
    finish_pending_waits(&store, TOOL);
    store
        .record_owned_run_start(TASK, "excluded-run", TOOL)
        .unwrap();
    let mut early = store.prepare_owned_execution_stall_scan(TOOL).unwrap();
    assert!(early.task_ids.is_empty());
    assert!(early.probe_task_ids.is_empty());
    early.skip_task(TASK);
    assert_eq!(
        store
            .finish_owned_execution_stall_scan(early, TOOL)
            .unwrap(),
        0
    );

    let mut due = store
        .prepare_owned_execution_stall_scan(TOOL + QUIET_MS)
        .unwrap();
    assert_eq!(due.changes.len(), 1);
    due.skip_task(TASK);
    assert_eq!(
        store
            .finish_owned_execution_stall_scan(due, TOOL + QUIET_MS)
            .unwrap(),
        0
    );
    assert!(notices(&store).is_empty());
    assert!(store
        .owned_execution_stalls_for_ids(&[TASK.into()])
        .unwrap()
        .is_empty());

    assert_eq!(
        store.scan_owned_execution_stalls(TOOL + QUIET_MS).unwrap(),
        1
    );
    let mut repeat = store
        .prepare_owned_execution_stall_scan(TOOL + QUIET_MS + REPEAT_MS)
        .unwrap();
    repeat.skip_task(TASK);
    assert_eq!(
        store
            .finish_owned_execution_stall_scan(repeat, TOOL + QUIET_MS + REPEAT_MS)
            .unwrap(),
        0
    );
    assert!(store
        .owned_execution_stalls_for_ids(&[TASK.into()])
        .unwrap()
        .is_empty());
    assert_eq!(
        notices(&store).len(),
        1,
        "exclusion also clears a prior stall without a recovery notice"
    );
}

#[test]
fn execution_clock_reset_restarts_all_wait_deadlines_even_with_stale_sources() {
    for (reason, limit) in [
        ("queued_send_not_admitted", QUEUED_MS),
        ("runner_ended_without_new_run", ENDED_MS),
        ("tool_call_running_long", TOOL_RUNNING_MS),
    ] {
        let (_dir, store) = fixture();
        specimen(&store);
        if reason != "queued_send_not_admitted" {
            finish_pending_waits(&store, TOOL);
        }
        if reason == "tool_call_running_long" {
            store
                .record_owned_run_start(TASK, "reset-run", TOOL)
                .unwrap();
            store
                .record_owned_tool_wait(TASK, Some("reset-run"), Some(TOOL), None)
                .unwrap();
        }
        let scan = store.prepare_owned_execution_stall_scan(OBSERVED).unwrap();
        assert_eq!(scan.changes.len(), 1);
        store
            .reset_owned_execution_stall_clock("task", TASK, OBSERVED)
            .unwrap();
        assert_eq!(
            store
                .finish_owned_execution_stall_scan(scan, OBSERVED)
                .unwrap(),
            0
        );

        // New movement must not erase the separate wait-clock baseline, nor
        // renew a still-running tool or queued send on every subsequent poll.
        store
            .record_owned_execution_movement("task", TASK, OBSERVED + 1, "runner_progress")
            .unwrap();
        assert_eq!(
            store
                .scan_owned_execution_stalls(OBSERVED + limit - 1)
                .unwrap(),
            0
        );
        assert_eq!(
            store.scan_owned_execution_stalls(OBSERVED + limit).unwrap(),
            1
        );
        assert_eq!(
            store.owned_task_stall(TASK, OBSERVED + limit).unwrap(),
            Some(Stall {
                since_ms: OBSERVED + limit,
                reason: reason.into(),
            })
        );
        assert_eq!(notices(&store).len(), 1);
    }
}

#[test]
fn quiet_scan_and_wait_tracking_never_read_the_wide_task_payload() {
    use prefrontal_core::manager::ManagerTaskStore;
    use std::sync::atomic::{AtomicUsize, Ordering};

    unsafe extern "C" fn deny_wide(
        data: *mut std::ffi::c_void,
        action: i32,
        table: *const std::ffi::c_char,
        column: *const std::ffi::c_char,
        _: *const std::ffi::c_char,
        _: *const std::ffi::c_char,
    ) -> i32 {
        if action == rusqlite::ffi::SQLITE_READ
            && !table.is_null()
            && !column.is_null()
            && unsafe { std::ffi::CStr::from_ptr(table) }.to_bytes() == b"manager_task"
            && unsafe { std::ffi::CStr::from_ptr(column) }.to_bytes() == b"substrate_run_json"
        {
            unsafe { &*(data as *const AtomicUsize) }.fetch_add(1, Ordering::SeqCst);
            rusqlite::ffi::SQLITE_DENY
        } else {
            rusqlite::ffi::SQLITE_OK
        }
    }

    let (_dir, store) = fixture();
    specimen(&store);
    finish_pending_waits(&store, TOOL);
    store
        .record_owned_run_start(TASK, "quiet-run", TOOL)
        .unwrap();
    let denied = AtomicUsize::new(0);
    // Guard both reader and writer paths, rather than only the connection
    // that happens to install the authorizer.
    store
        .legacy_reads_for_measurement
        .store(true, Ordering::Relaxed);
    store
        .with_conn(|c| {
            c.flush_prepared_statement_cache();
            assert_eq!(
                unsafe {
                    rusqlite::ffi::sqlite3_set_authorizer(
                        c.handle(),
                        Some(deny_wide),
                        &denied as *const _ as *mut std::ffi::c_void,
                    )
                },
                rusqlite::ffi::SQLITE_OK
            );
            Ok(())
        })
        .unwrap();
    assert!(
        store.get_task(TASK).is_err(),
        "the authorizer must reject a full task read"
    );
    assert!(denied.swap(0, Ordering::SeqCst) > 0);

    let result = (|| -> Result<(), CoreStoreError> {
        let early = store.prepare_owned_execution_stall_scan(TOOL)?;
        assert!(early.task_ids.is_empty());
        assert_eq!(store.finish_owned_execution_stall_scan(early, TOOL)?, 0);
        store.record_owned_execution_wait("task", TASK, TOOL)?;
        let mut waiting = store.prepare_owned_execution_stall_scan(TOOL + 1)?;
        assert_eq!(waiting.task_ids, [TASK]);
        assert!(waiting.task_was_waiting(TASK));
        waiting.skip_task(TASK);
        assert_eq!(
            store.finish_owned_execution_stall_scan(waiting, TOOL + 1)?,
            0
        );
        store.reset_owned_execution_stall_clock("task", TASK, TOOL + 2)?;
        let resumed = store.prepare_owned_execution_stall_scan(TOOL + 3)?;
        assert!(resumed.task_ids.is_empty());
        assert!(!resumed.task_was_waiting(TASK));
        assert_eq!(
            store.finish_owned_execution_stall_scan(resumed, TOOL + 3)?,
            0
        );
        Ok(())
    })();
    store
        .with_conn(|c| {
            assert_eq!(
                unsafe {
                    rusqlite::ffi::sqlite3_set_authorizer(c.handle(), None, std::ptr::null_mut())
                },
                rusqlite::ffi::SQLITE_OK
            );
            Ok(())
        })
        .unwrap();
    result.unwrap();
    assert_eq!(denied.load(Ordering::SeqCst), 0);
}

#[test]
fn scan_ignores_large_run_payload_and_views_read_only_stored_stalls() {
    let (_dir, store) = fixture();
    specimen(&store);
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE manager_task SET substrate_run_json=?2 WHERE background_task_id=?1",
                params![
                    TASK,
                    json!({"irrelevant":"x".repeat(1024*1024)}).to_string()
                ],
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(store.scan_owned_execution_stalls(OBSERVED).unwrap(), 1);
    heard(&store);
    finish_pending_waits(&store, OBSERVED + 1);
    store
        .record_owned_run_start(TASK, "resumed-view", OBSERVED + 1)
        .unwrap();
    store
        .record_owned_execution_movement("session", TASK, OBSERVED + 1, "tool_call")
        .unwrap();
    let ids = vec![TASK.into(), "not-on-this-page".into()];
    assert_eq!(store.owned_execution_stalls_for_ids(&ids).unwrap().len(), 1);
    assert_eq!(store.scan_owned_execution_stalls(OBSERVED + 1).unwrap(), 1);
    assert!(store
        .owned_execution_stalls_for_ids(&ids)
        .unwrap()
        .is_empty());
}

#[test]
fn task_source_uses_covering_index() {
    let (_dir, store) = fixture();
    specimen(&store);
    store
        .with_read(|c| {
            let plan = c
                .prepare(&format!(
                    "EXPLAIN QUERY PLAN {}",
                    include_str!("task_source.sql")
                ))?
                .query_map([TASK], |r| r.get::<_, String>(3))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert!(
                plan.iter().any(|line| line
                    .contains("SEARCH t USING COVERING INDEX manager_task_owned_stall_source_idx")),
                "{plan:?}"
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn a_finalized_task_is_read_without_the_partial_index_and_is_terminal() {
    let (_dir, store) = fixture();
    specimen(&store);
    let live = store
        .with_read(|c| super::execution(c, "task", TASK, None, false, OBSERVED))
        .unwrap()
        .expect("the unfinalized task is read through the covering index");
    assert!(!live.terminal);
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "UPDATE manager_task SET finalized_at=?2 WHERE background_task_id=?1",
                params![TASK, OBSERVED],
            )
        })
        .unwrap();
    let finalized = store
        .with_read(|c| super::execution(c, "task", TASK, None, false, OBSERVED))
        .unwrap()
        .expect("a finalized task is still read, by the fallback");
    assert!(finalized.terminal);
    assert_eq!(finalized.owner, live.owner);
    assert_eq!(finalized.work_item_id, live.work_item_id);
}

#[test]
fn consult_sessions_use_covering_index() {
    let (_dir, store) = fixture();
    store
        .with_read(|c| {
            let plan = c
                .prepare(&format!("EXPLAIN QUERY PLAN {CONSULT_SESSIONS}"))?
                .query_map(["ct_stalled"], |r| r.get::<_, String>(3))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert!(
                plan.iter().any(|line| line.contains(
                    "SEARCH llm_attempt USING COVERING INDEX llm_attempt_consult_session_idx"
                )),
                "{plan:?}"
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn candidate_queries_seek_live_indexes_and_include_existing_stalls() {
    let (_dir, store) = fixture();
    specimen(&store);
    store.with_read(|c| {
        for (query,index) in [(TASK_CANDIDATES,"ownership_live_tasks"),(SIDEKICK_CANDIDATES,"ownership_live_sidekicks"),
            (CONSULT_CANDIDATES,"ownership_live_consults")] {
            let plan=c.prepare(&format!("EXPLAIN QUERY PLAN {query}"))?.query_map([],|r|r.get::<_,String>(3))?.collect::<rusqlite::Result<Vec<_>>>()?;
            assert!(plan.iter().any(|line|line.contains("SEARCH") && line.contains(index)),"{plan:?}");
            assert!(plan.iter().any(|line|line.contains("SEARCH owned_execution_stall USING PRIMARY KEY")),"{plan:?}");
        }
        Ok(())
    }).unwrap();
    assert_eq!(store.scan_owned_execution_stalls(OBSERVED).unwrap(), 1);
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE manager_task SET task_state='completed' WHERE background_task_id=?1",
                [TASK],
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(
        store
            .prepare_owned_execution_stall_scan(OBSERVED + 1)
            .unwrap()
            .changes
            .len(),
        1
    );
}

#[test]
fn notice_copy_has_named_placeholder_slots_and_keeps_json_in_source_only() {
    let (_dir, store) = fixture();
    specimen(&store);
    store.scan_owned_execution_stalls(OBSERVED).unwrap();
    let notice = notices(&store).pop().unwrap();
    let wire = serde_json::to_value(&notice.notice).unwrap();
    let text = wire["content"]["text"].as_str().unwrap();
    assert!(
        text.contains(&format!("Your worker {TASK} looks stalled since ")),
        "{text}"
    );
    assert!(
        text.contains("The runner reports its last run as interrupted."),
        "{text}"
    );
    assert!(
        text.contains("3 messages to it are queued and not yet admitted."),
        "{text}"
    );
    assert!(
        text.contains(&format!("work(action=\"show\", id=\"{ITEM}\")")),
        "{text}"
    );
    assert!(!text.contains("TODO"), "{text}");
    assert!(!text.contains('{') && !text.contains('}'), "{text}");
    assert!(notice.source["owned_execution"]["queued_unadmitted"].is_array());
}

#[test]
fn git_probe_candidates_start_two_minutes_before_quiet_threshold() {
    let (_dir, store) = fixture();
    specimen(&store);
    let started = TOOL + 1;
    finish_pending_waits(&store, started);
    store
        .record_owned_run_start(TASK, "active-for-probe", started)
        .unwrap();
    let early = store
        .prepare_owned_execution_stall_scan(started + QUIET_MS - 120_001)
        .unwrap();
    assert!(early.probe_task_ids.is_empty());
    let near = store
        .prepare_owned_execution_stall_scan(started + QUIET_MS - 120_000)
        .unwrap();
    assert_eq!(near.probe_task_ids, vec![TASK.to_owned()]);
    assert!(near.changes.is_empty());
    let stalled = store
        .prepare_owned_execution_stall_scan(started + QUIET_MS)
        .unwrap();
    assert_eq!(stalled.probe_task_ids, vec![TASK.to_owned()]);
    assert_eq!(stalled.changes.len(), 1);
}

#[test]
fn repeated_pending_receipts_and_identical_refusals_do_not_write() {
    let (_dir, store) = fixture();
    let refusal = json!({"class":"transient","code":"account_selection_refused"});
    store
        .record_owned_send_refusal("session", "send", &refusal)
        .unwrap();
    let before = store.with_conn(|c| Ok(c.total_changes())).unwrap();
    for _ in 0..100 {
        store
            .record_owned_send_receipt("session", "send", true)
            .unwrap();
        store
            .record_owned_send_refusal("session", "send", &refusal)
            .unwrap();
    }
    assert_eq!(store.with_conn(|c| Ok(c.total_changes())).unwrap(), before);
    store
        .record_owned_send_receipt("session", "send", false)
        .unwrap();
    let after = store.with_conn(|c| Ok(c.total_changes())).unwrap();
    store
        .record_owned_send_receipt("session", "send", false)
        .unwrap();
    assert_eq!(store.with_conn(|c| Ok(c.total_changes())).unwrap(), after);
}

#[test]
fn failed_notice_transaction_does_not_lose_first_alert() {
    let (_dir, store) = fixture();
    specimen(&store);
    store.with_conn(|c|c.execute_batch("CREATE TRIGGER refuse_stall_notice BEFORE INSERT ON inbox_item WHEN NEW.family='owned_execution_stall' BEGIN SELECT RAISE(ABORT,'injected unavailable inbox'); END;")).unwrap();
    assert!(store.scan_owned_execution_stalls(OBSERVED).is_err());
    store
        .with_conn(|c| {
            assert_eq!(
                c.query_row("SELECT count(*) FROM owned_execution_stall", [], |r| r
                    .get::<_, i64>(0))?,
                0
            );
            c.execute_batch("DROP TRIGGER refuse_stall_notice")
        })
        .unwrap();
    assert_eq!(store.scan_owned_execution_stalls(OBSERVED + 1).unwrap(), 1);
    assert_eq!(notices(&store).len(), 1);
}

#[test]
fn reported_broca_episode_suppresses_monitor_until_removed_without_movement() {
    let (_dir, store) = fixture();
    specimen(&store);
    let progress =
        json!({"brocaStall":{"since":OBSERVED-60_000,"notified":true,"resolvedAt":OBSERVED}});
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE manager_task SET progress_json=?2 WHERE background_task_id=?1",
                params![TASK, progress.to_string()],
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(store.scan_owned_execution_stalls(OBSERVED).unwrap(), 0);
    assert_eq!(
        store
            .scan_owned_execution_stalls(OBSERVED + REPEAT_MS)
            .unwrap(),
        0
    );
    assert!(notices(&store).is_empty());
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE manager_task SET progress_json='{}' WHERE background_task_id=?1",
                [TASK],
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(
        store
            .scan_owned_execution_stalls(OBSERVED + REPEAT_MS + 1)
            .unwrap(),
        1
    );
    let alert = notices(&store).pop().unwrap();
    assert_eq!(
        alert.source["owned_execution"]["last_movement"]["at_ms"],
        TOOL
    );
    assert_eq!(
        alert.source["owned_execution"]["reason"],
        "queued_send_not_admitted"
    );
    assert_eq!(
        store
            .scan_owned_execution_stalls(OBSERVED + REPEAT_MS + 2)
            .unwrap(),
        0
    );
}

#[test]
fn optimistic_recheck_yields_to_a_broca_notice_posted_after_the_read() {
    let (_dir, store) = fixture();
    specimen(&store);
    let scan = store.prepare_owned_execution_stall_scan(OBSERVED).unwrap();
    assert_eq!(scan.changes.len(), 1);
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE manager_task SET progress_json=?2 WHERE background_task_id=?1",
                params![
                    TASK,
                    json!({"brocaStall":{"since":OBSERVED,"notified":true}}).to_string()
                ],
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(
        store
            .finish_owned_execution_stall_scan(scan, OBSERVED)
            .unwrap(),
        0
    );
    assert!(notices(&store).is_empty());
}

#[test]
fn an_open_broca_episode_retires_a_previous_monitor_row_without_recovery_news() {
    let (_dir, store) = fixture();
    specimen(&store);
    assert_eq!(store.scan_owned_execution_stalls(OBSERVED).unwrap(), 1);
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE manager_task SET progress_json=?2 WHERE background_task_id=?1",
                params![
                    TASK,
                    json!({"brocaStall":{"since":OBSERVED,"notified":true}}).to_string()
                ],
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(store.scan_owned_execution_stalls(OBSERVED + 1).unwrap(), 0);
    assert!(store
        .owned_execution_stalls_for_ids(&[TASK.into()])
        .unwrap()
        .is_empty());
    assert_eq!(notices(&store).len(), 1);
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE manager_task SET progress_json='{}' WHERE background_task_id=?1",
                [TASK],
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(store.scan_owned_execution_stalls(OBSERVED + 2).unwrap(), 1);
}

#[test]
fn unreported_or_malformed_episode_metadata_does_not_silence_the_monitor() {
    for episode in [
        json!({"since":OBSERVED,"notified":false}),
        json!({"notified":true}),
        json!({"since":true,"notified":true}),
        json!({"since":OBSERVED,"notified":1}),
        json!({"since":u64::MAX,"notified":true}),
    ] {
        let (_dir, store) = fixture();
        specimen(&store);
        store
            .with_conn(|c| {
                c.execute(
                    "UPDATE manager_task SET progress_json=?2 WHERE background_task_id=?1",
                    params![TASK, json!({"brocaStall":episode}).to_string()],
                )?;
                Ok(())
            })
            .unwrap();
        assert_eq!(store.scan_owned_execution_stalls(OBSERVED).unwrap(), 1);
    }
}

#[test]
fn a_paused_worker_is_not_a_stall_and_its_clock_restarts_at_resume() {
    let (_dir, store) = fixture();
    specimen(&store);
    store.scan_owned_execution_stalls(OBSERVED).unwrap();
    assert_eq!(notices(&store).len(), 1);
    store.with_conn(|c| {
        c.execute("INSERT INTO manager_task_pause(background_task_id,paused_by,paused_at,reason,resume_ask_ids_json)
            VALUES(?1,'head',?2,'waiting on a ruling','[]')",params![TASK,OBSERVED])?;
        Ok(())
    }).unwrap();
    // Paused on purpose: the open stall clears quietly and nothing repeats.
    assert_eq!(
        store
            .scan_owned_execution_stalls(OBSERVED + REPEAT_MS)
            .unwrap(),
        0
    );
    assert_eq!(notices(&store).len(), 1);
    assert!(store
        .owned_task_stall(TASK, OBSERVED + REPEAT_MS)
        .unwrap()
        .is_none());
}

fn worker_ask(store: &AlfonsoCoreStore, purpose: &str, at: i64) {
    store.with_conn(|c| {
        c.execute("INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,task_id,parent_session_id,owner_instance_id,question,blocking,asked_at,purpose)
            VALUES('worker-ask','parent_session',?1,?1,'head','broca','worker question',1,?2,?3)",params![TASK,at,purpose])?;
        Ok(())
    }).unwrap();
}

#[test]
fn blocking_worker_asks_clear_stalls_quietly_and_restart_the_clock_at_the_answer() {
    for purpose in ["general", "tool_permission"] {
        let (_dir, store) = fixture();
        specimen(&store);
        finish_pending_waits(&store, TOOL);
        store
            .record_owned_run_start(TASK, "asking-run", TOOL)
            .unwrap();
        let stalled = TOOL + QUIET_MS;
        assert_eq!(store.scan_owned_execution_stalls(stalled).unwrap(), 1);
        let asked = stalled + 1;
        worker_ask(&store, purpose, asked);
        store
            .record_owned_execution_movement("task", TASK, asked, "tool_call")
            .unwrap();

        let parked = asked + REPEAT_MS;
        assert!(store.owned_task_stall(TASK, parked).unwrap().is_none());
        let scan = store.prepare_owned_execution_stall_scan(parked).unwrap();
        assert!(scan.probe_task_ids.is_empty());
        assert_eq!(
            store
                .finish_owned_execution_stall_scan(scan, parked)
                .unwrap(),
            0
        );
        assert!(store
            .owned_execution_stalls_for_ids(&[TASK.into()])
            .unwrap()
            .is_empty());
        assert_eq!(
            store
                .scan_owned_execution_stalls(parked + REPEAT_MS)
                .unwrap(),
            0
        );
        assert_eq!(notices(&store).len(), 1);

        let answered = parked + REPEAT_MS + 1;
        store
            .with_conn(|c| {
                // The grace starts at the answer, even before it is delivered.
                c.execute(
                    "UPDATE ask_requests SET answered_at=?1 WHERE request_id='worker-ask'",
                    [answered],
                )?;
                Ok(())
            })
            .unwrap();
        assert_eq!(
            store
                .scan_owned_execution_stalls(answered + QUIET_MS - 1)
                .unwrap(),
            0
        );
        assert!(store
            .owned_task_stall(TASK, answered + QUIET_MS - 1)
            .unwrap()
            .is_none());
        assert_eq!(
            store
                .scan_owned_execution_stalls(answered + QUIET_MS)
                .unwrap(),
            1
        );
        assert_eq!(
            store.owned_task_stall(TASK, answered + QUIET_MS).unwrap(),
            Some(Stall {
                since_ms: answered + QUIET_MS,
                reason: "no_movement".into(),
            })
        );
        let items = notices(&store);
        assert_eq!(items.len(), 2);
        assert_eq!(items[1].source["moving_again"], false);
    }
}

#[test]
fn a_worker_ask_opened_after_discovery_prevents_a_stall_notice() {
    let (_dir, store) = fixture();
    specimen(&store);
    let scan = store.prepare_owned_execution_stall_scan(OBSERVED).unwrap();
    assert_eq!(scan.changes.len(), 1);
    worker_ask(&store, "general", OBSERVED);
    assert_eq!(
        store
            .finish_owned_execution_stall_scan(scan, OBSERVED)
            .unwrap(),
        0
    );
    assert!(notices(&store).is_empty());
}

#[test]
fn worker_ask_resolution_restarts_queued_cut_off_and_tool_wait_clocks() {
    for reason in [
        "queued_send_not_admitted",
        "runner_ended_without_new_run",
        "tool_call_running_long",
    ] {
        for resolution in ["answered_at", "canceled_at", "auto_proceeded_at"] {
            let (_dir, store) = fixture();
            specimen(&store);
            if reason != "queued_send_not_admitted" {
                finish_pending_waits(&store, TOOL);
            }
            if reason == "tool_call_running_long" {
                store
                    .record_owned_run_start(TASK, "asking-run", TOOL)
                    .unwrap();
                store
                    .record_owned_tool_wait(TASK, Some("asking-run"), Some(TOOL), None)
                    .unwrap();
            }
            worker_ask(&store, "tool_permission", TOOL);
            assert_eq!(store.scan_owned_execution_stalls(OBSERVED).unwrap(), 0);
            let resolved = OBSERVED + 1;
            store
                .with_conn(|c| {
                    c.execute(
                        &format!(
                            "UPDATE ask_requests SET {resolution}=?1 WHERE request_id='worker-ask'"
                        ),
                        [resolved],
                    )?;
                    Ok(())
                })
                .unwrap();
            let limit = match reason {
                "queued_send_not_admitted" => QUEUED_MS,
                "runner_ended_without_new_run" => ENDED_MS,
                _ => TOOL_RUNNING_MS,
            };
            assert_eq!(
                store
                    .scan_owned_execution_stalls(resolved + limit - 1)
                    .unwrap(),
                0
            );
            assert_eq!(
                store.scan_owned_execution_stalls(resolved + limit).unwrap(),
                1
            );
            assert_eq!(
                store.owned_task_stall(TASK, resolved + limit).unwrap(),
                Some(Stall {
                    since_ms: resolved + limit,
                    reason: reason.into(),
                })
            );
        }
    }
}

#[test]
fn paused_consult_and_campaign_stalls_clear_and_restart_the_clock_at_resume() {
    for kind in ["verdict", "spec"] {
        let (_dir, store) = fixture();
        store.with_conn(|c| {
            c.execute("INSERT INTO consult(consult_id,consult_kind,caller_kind,caller_session,caller_directory,prompt_json,resolved_scope_json,phase,created_at,updated_at,caller_origin_dir,caller_project_id,caller_project_id_provisional)
                VALUES('ct_pause_watch',?1,'primary','head','/fixture','{}','{}','fanout',?2,?2,'/fixture','project_fixture',0)",params![kind,CREATED])?;
            Ok(())
        }).unwrap();
        let first = CREATED + QUIET_MS;
        assert_eq!(store.scan_owned_execution_stalls(first).unwrap(), 1);
        let count = notices(&store).len();
        assert!(store
            .record_consult_pause(
                "ct_pause_watch",
                "pause-watch",
                "head",
                "fixture consult watch hold",
                first
            )
            .unwrap());
        let resumed = first + REPEAT_MS;
        assert_eq!(store.scan_owned_execution_stalls(resumed).unwrap(), 0);
        assert_eq!(notices(&store).len(), count);
        store
            .complete_consult_resume("pause-watch", &[], resumed)
            .unwrap();
        assert_eq!(
            store
                .scan_owned_execution_stalls(resumed + QUIET_MS - 1)
                .unwrap(),
            0
        );
        assert_eq!(
            store
                .scan_owned_execution_stalls(resumed + QUIET_MS)
                .unwrap(),
            1
        );
    }
}

#[test]
fn a_campaign_waiting_on_its_slices_or_owner_is_not_a_stall() {
    let (_dir, store) = fixture();
    store.with_conn(|c| {
        for (id, kind, phase) in [
            ("ct_dispatching", "spec", "dispatch"),
            ("ct_clarifying", "spec", "clarify"),
            ("ct_reviewing", "spec", "fanout"),
        ] {
            c.execute("INSERT INTO consult(consult_id,consult_kind,caller_kind,caller_session,caller_directory,prompt_json,resolved_scope_json,phase,created_at,updated_at,caller_origin_dir,caller_project_id,caller_project_id_provisional)
                VALUES(?1,?2,'primary','head','/fixture','{}','{}',?3,?4,?4,'/fixture','project_fixture',0)",params![id,kind,phase,CREATED])?;
        }
        Ok(())
    }).unwrap();
    assert_eq!(
        store
            .scan_owned_execution_stalls(CREATED + QUIET_MS)
            .unwrap(),
        1,
        "only the campaign running review rounds can stall"
    );
    let notice = notices(&store).pop().unwrap();
    let wire = serde_json::to_value(&notice.notice).unwrap();
    let text = wire["content"]["text"].as_str().unwrap();
    // A campaign in fanout takes no work(action="prompt") without a pending
    // owner ask, and its runner state belongs to one seat, so the notice keeps
    // the stall opening but offers show and cancel and leaves the run state out.
    assert!(
        text.starts_with("Your spec campaign ct_reviewing looks stalled since "),
        "{text}"
    );
    assert!(
        text.ends_with("Check it with work(action=\"show\", id=\"ct_reviewing\"), or cancel it with work(action=\"cancel\", id=\"ct_reviewing\"). It takes work(action=\"prompt\") only while it waits on your answer."),
        "{text}"
    );
    assert!(!text.contains("work(action=\"prompt\", id="), "{text}");

    // Reaching dispatch ends the open stall quietly: the slices carry the work now.
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE consult SET phase='dispatch' WHERE consult_id='ct_reviewing'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(
        store
            .scan_owned_execution_stalls(CREATED + QUIET_MS + REPEAT_MS)
            .unwrap(),
        0
    );
    assert_eq!(notices(&store).len(), 1);
    let open: i64 = store
        .with_read(|c| {
            c.query_row(
                "SELECT count(*) FROM owned_execution_stall WHERE kind='consult'",
                [],
                |r| r.get(0),
            )
        })
        .unwrap();
    assert_eq!(open, 0);
}

fn seed_owned_spec_campaign(store: &AlfonsoCoreStore, id: &str) {
    store
        .seed_spec_campaign(
            &crate::work_graph_fixtures::spec_test::SpecCampaignFixture {
                campaign_id: id.into(),
                caller_kind: "primary".into(),
                caller_session: Some("head".into()),
                caller_directory: "/fixture".into(),
                prompt_json: "{}".into(),
                resolved_scope_json: "{}".into(),
                roster_json: "[]".into(),
                selection_mode: "roster".into(),
                effective_config_json: None,
                available_models_json: "[]".into(),
                exclude_route_keys_json: "[]".into(),
                subscription_keys_json: "[]".into(),
                caller_provider_id: "provider".into(),
                panel_context: None,
                caller_harness: None,
                caller_identity: Some(crate::ProjectIdentitySnapshot {
                    origin_dir: "/fixture".into(),
                    project_id: "project_fixture".into(),
                    provisional: false,
                    provisional_since: None,
                }),
            },
            CREATED,
        )
        .unwrap();
}

fn reviewing_spec_campaign(store: &AlfonsoCoreStore, id: &str) {
    seed_owned_spec_campaign(store, id);
    store.with_conn(|c| {
        c.execute("UPDATE consult SET consult_kind='spec',phase='fanout',round=0 WHERE consult_id=?1",[id])?;
        c.execute("UPDATE campaign SET phase='fanout',round_cursor=1,holding_reason='escalation_parked' WHERE campaign_id=?1",[id])?;
        c.execute("INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,task_id,parent_session_id,owner_instance_id,question,blocking,asked_at)
            VALUES(?1,'parent_session',?2,?2,'head','broca','Continue or park for chair rulings?',1,?3)",params![format!("owner-loop-{id}-r0"),id,CREATED])?;
        Ok(())
    }).unwrap();
}

fn seating_wall(store: &AlfonsoCoreStore, id: &str, answer: Option<&str>) {
    seed_owned_spec_campaign(store, id);
    store.with_conn(|c| {
        c.execute("UPDATE consult SET phase='spec_rounds_pending',round=-1 WHERE consult_id=?1", [id])?;
        c.execute("UPDATE campaign SET phase='spec_rounds_pending',round_cursor=-1,holding_reason='rounds_deferred_to_later_slice' WHERE campaign_id=?1", [id])?;
        c.execute("INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,task_id,
                   parent_session_id,owner_instance_id,question,blocking,asked_at,answer,answered_at,options_json)
                   VALUES(?1,'parent_session',?2,?2,'head','broca','Only 1 of 4 seats are live.',1,?3,?4,?5,?6)",
                  params![format!("owner-loop-wall-{id}-seating"), id, CREATED, answer,
                          answer.map(|_| CREATED + 1),
                          r#"[{"label":"continue with the seats available"},{"label":"keep parked"}]"#])?;
        Ok(())
    }).unwrap();
}

#[test]
fn an_owner_parked_spec_recovery_wall_does_not_alert() {
    let (_dir, store) = fixture();
    seating_wall(&store, "ct_seating_keep", Some("Keep parked."));
    seating_wall(
        &store,
        "ct_seating_hold",
        Some("Hold for another reviewer."),
    );

    let id = "ct_rejected_plan_keep";
    seed_owned_spec_campaign(&store, id);
    store.with_conn(|c| {
        c.execute("UPDATE consult SET phase='synthesize' WHERE consult_id=?1", [id])?;
        c.execute("UPDATE campaign SET phase='synthesize' WHERE campaign_id=?1", [id])?;
        c.execute("INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,task_id,
                   parent_session_id,owner_instance_id,question,blocking,asked_at,answer,answered_at,options_json)
                   VALUES(?1,'parent_session',?2,?2,'head','broca','The slice plan was rejected.',1,?3,?4,?5,?6)",
                  params![format!("slice-plan-rejected-empty_slice_plan-{id}"), id, CREATED,
                          "2) Keep parked.", CREATED + 1,
                          r#"[{"label":"refire to regenerate the slice plan"},{"label":"keep parked"}]"#])?;
        Ok(())
    }).unwrap();

    assert_eq!(
        store
            .scan_owned_execution_stalls(CREATED + QUIET_MS)
            .unwrap(),
        0
    );
    assert!(notices(&store).is_empty());
}

#[test]
fn a_spec_seating_wall_without_a_park_answer_still_alerts() {
    let (_dir, store) = fixture();
    seating_wall(&store, "ct_seating_unanswered", None);
    seating_wall(
        &store,
        "ct_seating_continue",
        Some("  Continue with the seats available!  "),
    );

    assert_eq!(
        store
            .scan_owned_execution_stalls(CREATED + QUIET_MS)
            .unwrap(),
        2
    );
    assert_eq!(notices(&store).len(), 2);
}

fn park_spec_campaign(store: &AlfonsoCoreStore, id: &str, at: i64) {
    use crate::{InsertSpecDecisionInput, SpecDecisionKind, SpecDecisionVerdict};
    store
        .consume_spec_owner_answer(
            &InsertSpecDecisionInput {
                campaign_id: id.into(),
                round_index: 0,
                kind: SpecDecisionKind::OwnerAnswer,
                verdict: Some(SpecDecisionVerdict::Escalate),
                trigger: None,
                trajectory_json: "[]".into(),
                novelty_rate: None,
                chair_supply_ids_json: "[]".into(),
                section_citations_json: "[]".into(),
                payload_text: r#"{"decision":"park","answer":"park for chair rulings"}"#.into(),
                actor: "campaign_owner".into(),
                created_at_ms: at,
            },
            &format!("owner-loop-{id}-r0"),
            "park for chair rulings",
            Some("head"),
            at,
        )
        .unwrap();
}

#[test]
fn an_owner_parked_spec_campaign_is_not_a_stall_at_any_age() {
    let (_dir, store) = fixture();
    let id = "ct_owner_parked";
    reviewing_spec_campaign(&store, id);
    park_spec_campaign(&store, id, CREATED + 1);
    for age in [QUIET_MS, QUIET_MS + REPEAT_MS, 30 * 24 * REPEAT_MS] {
        assert_eq!(store.scan_owned_execution_stalls(CREATED + age).unwrap(), 0);
    }
    assert!(notices(&store).is_empty());
    let open: i64 = store.with_read(|c| c.query_row("SELECT count(*) FROM owned_execution_stall WHERE kind='consult' AND execution_id=?1", [id], |r| r.get(0))).unwrap();
    assert_eq!(open, 0);
}

#[test]
fn an_owner_parked_spec_campaign_closes_its_open_stall_quietly() {
    let (_dir, store) = fixture();
    let id = "ct_park_after_alert";
    reviewing_spec_campaign(&store, id);
    assert_eq!(
        store
            .scan_owned_execution_stalls(CREATED + QUIET_MS)
            .unwrap(),
        1
    );
    let parked_at = CREATED + QUIET_MS + 1;
    park_spec_campaign(&store, id, parked_at);
    // Parking is not recovery news, even if work moved after the original alert.
    store
        .record_owned_execution_movement("consult", id, parked_at, "phase_advanced")
        .unwrap();
    assert_eq!(store.scan_owned_execution_stalls(parked_at + 1).unwrap(), 0);
    assert_eq!(notices(&store).len(), 1);
    let open: i64 = store.with_read(|c| c.query_row("SELECT count(*) FROM owned_execution_stall WHERE kind='consult' AND execution_id=?1", [id], |r| r.get(0))).unwrap();
    assert_eq!(open, 0);
}

#[test]
fn a_spec_campaign_parked_after_discovery_is_not_reported() {
    let (_dir, store) = fixture();
    let id = "ct_park_after_discovery";
    reviewing_spec_campaign(&store, id);
    let now = CREATED + QUIET_MS;
    let scan = store.prepare_owned_execution_stall_scan(now).unwrap();
    assert_eq!(scan.changes.len(), 1);
    park_spec_campaign(&store, id, now + 1);
    assert_eq!(
        store
            .finish_owned_execution_stall_scan(scan, now + 2)
            .unwrap(),
        0
    );
    assert!(notices(&store).is_empty());
}

#[test]
fn sidekick_and_consult_are_owned_and_use_work_movement() {
    let (_dir, store) = fixture();
    store
        .record_agent_sidekick_request("sk_stalled", OWNER, "fixture", None, "brief", CREATED)
        .unwrap();
    store.with_conn(|c| {
        c.execute("INSERT INTO consult(consult_id,consult_kind,caller_kind,caller_session,caller_directory,prompt_json,resolved_scope_json,phase,created_at,updated_at,caller_origin_dir,caller_project_id,caller_project_id_provisional)
            VALUES('ct_stalled','verdict','primary','head','/fixture','{}','{}','classify',?1,?1,'/fixture','project_fixture',0)",[CREATED])?;
        Ok(())
    }).unwrap();
    assert_eq!(
        store
            .scan_owned_execution_stalls(CREATED + QUIET_MS - 1)
            .unwrap(),
        0
    );
    assert_eq!(
        store
            .scan_owned_execution_stalls(CREATED + QUIET_MS)
            .unwrap(),
        2
    );
    let mut kinds = notices(&store)
        .iter()
        .map(|n| {
            n.source["owned_execution"]["kind"]
                .as_str()
                .unwrap()
                .to_owned()
        })
        .collect::<Vec<_>>();
    kinds.sort();
    assert_eq!(kinds, ["consult", "sidekick"]);
    for (kind, id) in [("sidekick", "sk_stalled"), ("consult", "ct_stalled")] {
        store
            .record_owned_execution_movement(kind, id, CREATED + QUIET_MS + 1, "runner_step")
            .unwrap();
    }
    assert_eq!(
        store
            .scan_owned_execution_stalls(CREATED + QUIET_MS + 1)
            .unwrap(),
        2
    );
    assert_eq!(
        store
            .scan_owned_execution_stalls(CREATED + QUIET_MS + 2)
            .unwrap(),
        0
    );
}

#[test]
fn consult_routing_wait_suppresses_owned_stalls_and_rechecks_before_publication() {
    let (_dir, store) = fixture();
    let id = "ct_routing_wait";
    store.with_conn(|c| c.execute(
        "INSERT INTO consult(consult_id,consult_kind,caller_kind,caller_session,caller_directory,prompt_json,resolved_scope_json,phase,created_at,updated_at,caller_origin_dir,caller_project_id,caller_project_id_provisional)
         VALUES(?1,'verdict','primary','head','/fixture','{}','{}','synthesize',?2,?2,'/fixture','project_fixture',0)", params![id, CREATED])).unwrap();
    let now = CREATED + 3_600_000;
    let scan = store.prepare_owned_execution_stall_scan(now).unwrap();
    assert_eq!(scan.changes.len(), 1);
    let retry = now + 15 * 60_000;
    store
        .defer_consult_routing(
            id,
            Some(r#"{"routingWait":{"reason":"quota_exhausted"}}"#),
            Some(retry),
        )
        .unwrap();
    assert_eq!(
        store.finish_owned_execution_stall_scan(scan, now).unwrap(),
        0
    );
    assert!(notices(&store).is_empty());
    assert_eq!(store.scan_owned_execution_stalls(retry - 1).unwrap(), 0);
    assert!(notices(&store).is_empty());
    assert_eq!(
        store
            .scan_owned_execution_stalls(retry + QUIET_MS - 1)
            .unwrap(),
        0
    );
    assert_eq!(
        store.scan_owned_execution_stalls(retry + QUIET_MS).unwrap(),
        1,
        "a retry that has been overdue for the quiet window is a stall"
    );
    store
        .defer_consult_routing(
            id,
            Some(r#"{"routingWait":{"reason":"quota_exhausted"}}"#),
            Some(retry + 2 * QUIET_MS),
        )
        .unwrap();
    assert_eq!(
        store
            .scan_owned_execution_stalls(retry + QUIET_MS + 1)
            .unwrap(),
        0
    );
    assert!(
        store
            .owned_execution_stalls_for_ids(&[id.into()])
            .unwrap()
            .is_empty(),
        "entering a hold clears the old stall"
    );
}

fn consult_with_cut_off_seat(store: &AlfonsoCoreStore, kind: &str) {
    store.with_conn(|c| {
        c.execute("INSERT INTO consult(consult_id,consult_kind,caller_kind,caller_session,caller_directory,prompt_json,resolved_scope_json,phase,created_at,updated_at,caller_origin_dir,caller_project_id,caller_project_id_provisional)
            VALUES('ct_cut_off',?1,'primary','head','/fixture','{}','{}','fanout',?2,?2,'/fixture','project_fixture',0)",params![kind,CREATED])?;
        c.execute("INSERT INTO llm_attempt(attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,phase_epoch,payload_digest,session_id,send_id,state,next_action_at,created_at)
            VALUES('att_cut_off','ct_cut_off',?1,'fanout',0,'seat',1,0,'d','ses_cut_off','send_cut_off','failed',?2,?2)",params![kind,CREATED])?;
        Ok(())
    }).unwrap();
    store
        .record_owned_run_start("ses_cut_off", "run_cut_off", STARTED)
        .unwrap();
    store
        .observe_owned_runner("ses_cut_off", "run_cut_off", "interrupted", None, ENDED)
        .unwrap();
}

const ROUTING_RETRY: i64 = ENDED + 60 * 60_000;

fn defer_replacement_seat(store: &AlfonsoCoreStore, kind: &str, reason: &str) {
    store.with_conn(|c| c.execute("INSERT INTO llm_attempt(attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,replacement_n,phase_epoch,payload_digest,session_id,send_id,state,next_action_at,created_at)
        VALUES('att_retry','ct_cut_off',?1,'fanout',0,'seat',1,1,0,'d','ses_retry','send_retry','prepared',?2,?2)",params![kind,ENDED])).unwrap();
    let wait =
        json!({"routingWait": {"reason": reason, "retry_at": ROUTING_RETRY, "deadline": i64::MAX}});
    assert!(store
        .defer_routing_attempt("att_retry", &wait.to_string(), ROUTING_RETRY)
        .unwrap());
}

#[test]
fn cut_off_consult_seat_waiting_for_quota_does_not_stall_before_retry() {
    let (_dir, store) = fixture();
    consult_with_cut_off_seat(&store, "verdict");
    let scan = store
        .prepare_owned_execution_stall_scan(ENDED + ENDED_MS)
        .unwrap();
    defer_replacement_seat(&store, "verdict", "quota_exhausted");
    assert_eq!(
        store
            .finish_owned_execution_stall_scan(scan, ENDED + ENDED_MS)
            .unwrap(),
        0
    );
    assert_eq!(
        store
            .scan_owned_execution_stalls(ROUTING_RETRY - 1)
            .unwrap(),
        0
    );
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE llm_attempt SET state='sent' WHERE attempt_id='att_retry'",
                [],
            )
        })
        .unwrap();
    store
        .record_owned_run_start("ses_retry", "run_retry", ROUTING_RETRY)
        .unwrap();
    assert_eq!(
        store
            .scan_owned_execution_stalls(ROUTING_RETRY + ENDED_MS)
            .unwrap(),
        0
    );
    assert!(notices(&store).is_empty());
}

#[test]
fn cut_off_campaign_seat_stalls_five_minutes_after_missed_routing_retry() {
    let (_dir, store) = fixture();
    consult_with_cut_off_seat(&store, "spec");
    defer_replacement_seat(&store, "spec", "concurrency_full");
    assert_eq!(
        store
            .scan_owned_execution_stalls(ROUTING_RETRY + ENDED_MS - 1)
            .unwrap(),
        0
    );
    assert_eq!(
        store
            .scan_owned_execution_stalls(ROUTING_RETRY + ENDED_MS)
            .unwrap(),
        1
    );
    let facts = &notices(&store)[0].source["owned_execution"];
    assert_eq!(facts["reason"], "runner_ended_without_new_run");
    assert_eq!(facts["stalled_since_ms"], ROUTING_RETRY + ENDED_MS);
}

#[test]
fn cut_off_consult_seat_without_a_wait_stalls_after_five_minutes() {
    let (_dir, store) = fixture();
    consult_with_cut_off_seat(&store, "verdict");
    assert_eq!(
        store
            .scan_owned_execution_stalls(ENDED + ENDED_MS - 1)
            .unwrap(),
        0
    );
    assert_eq!(
        store.scan_owned_execution_stalls(ENDED + ENDED_MS).unwrap(),
        1
    );
    assert_eq!(
        notices(&store)[0].source["owned_execution"]["reason"],
        "runner_ended_without_new_run"
    );
}

#[test]
fn a_routing_wait_does_not_hide_another_campaign_seats_queued_send() {
    let (_dir, store) = fixture();
    consult_with_cut_off_seat(&store, "spec");
    defer_replacement_seat(&store, "spec", "account_pool_exhausted");
    store.with_conn(|c| {
        c.execute("INSERT INTO llm_attempt(attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,phase_epoch,payload_digest,session_id,send_id,state,next_action_at,created_at)
            VALUES('att_other','ct_cut_off','spec','fanout',0,'other-seat',1,0,'d','ses_other','send_other','prepared',?1,?1)",[ENDED])?;
        c.execute("INSERT INTO owned_execution_pending_send(session_id,send_id,queued_at_ms)
            VALUES('ses_retry','send_retry',?1),('ses_other','send_other',?1+1000)",[ENDED])?;
        Ok(())
    }).unwrap();
    let due = ENDED + 1000 + QUEUED_MS;
    assert_eq!(store.scan_owned_execution_stalls(due - 1).unwrap(), 0);
    assert_eq!(store.scan_owned_execution_stalls(due).unwrap(), 1);
    assert!(notice_text(&notices(&store)[0]).contains("att_other has waited"));
}

const CUT_OFF_MASON_RUN: &str = "run-cut-off-mason";
const MASON_EFFECT_CREATED: i64 = ENDED - 279;
const MASON_RETRY: i64 = MASON_EFFECT_CREATED + 900_000;

fn cut_off_mason(store: &AlfonsoCoreStore) {
    specimen(store);
    finish_pending_waits(store, ENDED);
    store
        .record_owned_run_start(TASK, CUT_OFF_MASON_RUN, STARTED)
        .unwrap();
    store
        .observe_owned_runner(TASK, CUT_OFF_MASON_RUN, "error", None, ENDED)
        .unwrap();
}

fn defer_cut_off_mason(store: &AlfonsoCoreStore, run: Option<&str>, created: i64, retry: i64) {
    let payload = run.map_or_else(|| json!({}), |run| json!({"broca_account_retry_run": run}));
    let intent = prefrontal_core::effects::types::RecordIntentInput {
        effect_id: "mason-routing-retry".into(),
        task_id: Some(TASK.into()),
        effect_type: "prompt_session".into(),
        target_session: Some(TASK.into()),
        owner_provider: "substrate:broca".into(),
        intent_epoch: 0,
        transport: None,
        payload_json: payload.to_string(),
        reconcile_deadline: None,
    };
    let wait = json!({"routingWait": {"reason": "account_limit_exhausted", "retry_at": retry, "deadline": i64::MAX}});
    store
        .record_routing_retry_effect(
            &intent,
            "account_limit_exhausted",
            &wait.to_string(),
            retry,
            created,
        )
        .unwrap();
}

#[test]
fn a_cut_off_mason_stalls_only_after_its_scheduled_routing_retry_and_grace() {
    let (_dir, store) = fixture();
    cut_off_mason(&store);
    defer_cut_off_mason(
        &store,
        Some(CUT_OFF_MASON_RUN),
        MASON_EFFECT_CREATED,
        MASON_RETRY,
    );
    assert_eq!(
        store.scan_owned_execution_stalls(ENDED + ENDED_MS).unwrap(),
        0,
        "the current run's retry was recorded 279 ms before the runner end"
    );
    assert_eq!(
        store
            .scan_owned_execution_stalls(MASON_RETRY + ENDED_MS - 1)
            .unwrap(),
        0
    );
    assert_eq!(
        store
            .scan_owned_execution_stalls(MASON_RETRY + ENDED_MS)
            .unwrap(),
        1
    );
    assert_eq!(
        notices(&store)[0].source["owned_execution"]["stalled_since_ms"],
        MASON_RETRY + ENDED_MS
    );
}

#[test]
fn a_cut_off_mason_rejects_a_late_retry_for_an_earlier_run() {
    let (_dir, store) = fixture();
    cut_off_mason(&store);
    defer_cut_off_mason(&store, Some("run-earlier-mason"), ENDED + 1, MASON_RETRY);
    assert_eq!(
        store.scan_owned_execution_stalls(ENDED + ENDED_MS).unwrap(),
        1
    );
    assert_eq!(
        notices(&store)[0].source["owned_execution"]["stalled_since_ms"],
        ENDED + ENDED_MS
    );
}

/// A head's message that the account refused waits with a next check of its own. The refused
/// send can end as a run after the message was recorded, and the worker isn't stalled then.
#[test]
fn a_message_that_waits_for_the_account_is_no_stall() {
    for created in [MASON_EFFECT_CREATED, ENDED] {
        let (_dir, store) = fixture();
        cut_off_mason(&store);
        defer_cut_off_mason(&store, None, created, MASON_RETRY);
        let due = MASON_RETRY + ENDED_MS;
        assert_eq!(store.scan_owned_execution_stalls(due - 1).unwrap(), 0);
        assert_eq!(store.scan_owned_execution_stalls(due).unwrap(), 1);
    }
}

#[test]
fn a_cut_off_mason_keeps_the_time_rule_without_two_nonempty_run_ids() {
    for (current, recorded, created, due) in [
        (
            Some(CUT_OFF_MASON_RUN),
            Some(""),
            MASON_EFFECT_CREATED,
            ENDED + ENDED_MS,
        ),
        (
            Some(CUT_OFF_MASON_RUN),
            Some(""),
            ENDED + 1,
            MASON_RETRY + ENDED_MS,
        ),
        (
            Some(""),
            Some(CUT_OFF_MASON_RUN),
            ENDED + 1,
            MASON_RETRY + ENDED_MS,
        ),
        (
            None,
            Some(CUT_OFF_MASON_RUN),
            ENDED + 1,
            MASON_RETRY + QUIET_MS,
        ),
    ] {
        let (_dir, store) = fixture();
        cut_off_mason(&store);
        if current != Some(CUT_OFF_MASON_RUN) {
            store
                .with_conn(|c| match current {
                    Some(run) => c.execute(
                        "UPDATE owned_execution_runner SET run_id=?2 WHERE session_id=?1",
                        params![TASK, run],
                    ),
                    None => c.execute(
                        "DELETE FROM owned_execution_runner WHERE session_id=?1",
                        [TASK],
                    ),
                })
                .unwrap();
        }
        defer_cut_off_mason(&store, recorded, created, MASON_RETRY);
        assert_eq!(
            store.scan_owned_execution_stalls(due - 1).unwrap(),
            0,
            "{current:?} / {recorded:?} at {created}"
        );
        assert_eq!(
            store.scan_owned_execution_stalls(due).unwrap(),
            1,
            "{current:?} / {recorded:?} at {created}"
        );
    }
}

#[test]
fn a_cut_off_mason_retry_does_not_follow_a_newer_admission() {
    let (_dir, store) = fixture();
    cut_off_mason(&store);
    defer_cut_off_mason(
        &store,
        Some(CUT_OFF_MASON_RUN),
        MASON_EFFECT_CREATED,
        MASON_RETRY,
    );
    let start = ENDED + 10_000;
    store
        .record_owned_run_start(TASK, "run-replacement-mason", start)
        .unwrap();
    assert_eq!(
        store.owned_task_stall(TASK, start + QUIET_MS - 1).unwrap(),
        None
    );
    assert_eq!(
        store
            .owned_task_stall(TASK, start + QUIET_MS)
            .unwrap()
            .unwrap()
            .since_ms,
        start + QUIET_MS
    );

    let end = start + 10_000;
    store
        .observe_owned_runner(TASK, "run-replacement-mason", "error", None, end)
        .unwrap();
    assert_eq!(
        store
            .scan_owned_execution_stalls(end + ENDED_MS - 1)
            .unwrap(),
        0
    );
    assert_eq!(
        store.scan_owned_execution_stalls(end + ENDED_MS).unwrap(),
        1
    );
    assert_eq!(
        notices(&store)[0].source["owned_execution"]["stalled_since_ms"],
        end + ENDED_MS
    );
}

#[test]
fn a_cut_off_mason_retry_is_read_again_before_publishing_a_stall() {
    let (_dir, store) = fixture();
    cut_off_mason(&store);
    let now = ENDED + ENDED_MS;
    let scan = store.prepare_owned_execution_stall_scan(now).unwrap();
    assert_eq!(scan.changes.len(), 1);

    defer_cut_off_mason(
        &store,
        Some(CUT_OFF_MASON_RUN),
        MASON_EFFECT_CREATED,
        MASON_RETRY,
    );
    assert_eq!(
        store.finish_owned_execution_stall_scan(scan, now).unwrap(),
        0
    );
    assert!(notices(&store).is_empty());
}

#[test]
fn a_cut_off_mason_retry_moves_direct_and_indirect_board_deadlines() {
    use prefrontal_core::rooms::{
        BoardEtaSource, BoardLaneElement, BoardUpdateInput, RoomIdentity,
    };

    let (_dir, store) = fixture();
    cut_off_mason(&store);
    let owner = RoomIdentity::new("opencode", "head");
    let post_wait = |title, reference| {
        let update = store
            .board_owner_update(
                &owner,
                &BoardUpdateInput {
                    ops: vec![
                        json!({"op":"lane","lane":{"title":title,"status":"open","items":[
                            {"text":title,"state":"blocked","wait":{"ref":reference}}
                        ]}}),
                    ],
                    now: Some(ENDED),
                },
            )
            .unwrap();
        assert_eq!(update.refused_count, 0, "{update:?}");
        update.results[0]["result"]["items"][0]["id"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    let direct = post_wait("Direct", format!("work:{ITEM}"));
    let indirect = post_wait("Indirect", format!("item:{OWNER}/{direct}"));
    let assert_board_due = |now, due| {
        let (_, board) = store.board_agent_state_with_change_seq(OWNER, now).unwrap();
        for id in [direct.as_str(), indirect.as_str()] {
            let item = board
                .lane_blocks
                .iter()
                .find_map(|block| match block {
                    BoardLaneElement::Lane(lane) => lane.items.iter().find(|item| item.id == id),
                    _ => None,
                })
                .unwrap();
            assert_eq!(item.eta_ms, Some(due), "{id}");
            assert_eq!(item.eta_source, Some(BoardEtaSource::Wait), "{id}");
        }
    };
    assert_eq!(store.scan_owned_execution_stalls(ENDED).unwrap(), 0);
    assert_board_due(ENDED, ENDED + ENDED_MS);
    defer_cut_off_mason(
        &store,
        Some(CUT_OFF_MASON_RUN),
        MASON_EFFECT_CREATED,
        MASON_RETRY,
    );
    assert_eq!(store.scan_owned_execution_stalls(ENDED + 1).unwrap(), 0);
    assert_board_due(ENDED + 1, MASON_RETRY + ENDED_MS);
}

#[test]
fn a_mason_waiting_to_launch_uses_its_recorded_routing_retry() {
    let (_dir, store) = fixture();
    let progress = json!({"masonAccountLaunchWait":{"since":CREATED,"wait":{
        "reason":"routing_outage","retry_at":ROUTING_RETRY,"deadline":i64::MAX
    }}});
    store.with_conn(|c| c.execute(
        "INSERT INTO manager_task(background_task_id,parent_session_id,agent,substrate,task_state,status_snapshot,time_created,time_updated,progress_json)
         VALUES(?1,'head','mason','broca','pending','pending',?2,?2,?3)",
        params![TASK, CREATED, progress.to_string()],
    )).unwrap();
    assert_eq!(
        store
            .scan_owned_execution_stalls(ROUTING_RETRY + QUIET_MS - 1)
            .unwrap(),
        0
    );
    assert_eq!(
        store
            .scan_owned_execution_stalls(ROUTING_RETRY + QUIET_MS)
            .unwrap(),
        1
    );
    assert_eq!(
        notices(&store)[0].source["owned_execution"]["reason"],
        "no_movement"
    );
}

const SEAT_QUEUED: i64 = CREATED + 10_000;

/// A spec campaign in review fanout with two seats: `att_replied` ran and
/// completed, while the runner never admitted `att_waiting`'s message.
fn campaign_with_unadmitted_seat(store: &AlfonsoCoreStore, id: &str) {
    store.with_conn(|c| {
        c.execute("INSERT INTO consult(consult_id,consult_kind,caller_kind,caller_session,caller_directory,prompt_json,resolved_scope_json,phase,created_at,updated_at,caller_origin_dir,caller_project_id,caller_project_id_provisional)
            VALUES(?1,'spec','primary','head','/fixture','{}','{}','fanout',?2,?2,'/fixture','project_fixture',0)",params![id,CREATED])?;
        for (attempt, state) in [("att_replied", "replied"), ("att_waiting", "prepared")] {
            c.execute("INSERT INTO llm_attempt (attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,phase_epoch,payload_digest,session_id,send_id,state,next_action_at,created_at)
                VALUES (?1,?2,'spec','fanout',0,?1,1,0,'d',?3,?4,?5,?6,?6)",
                params![attempt,id,format!("ses-{attempt}"),format!("send-{attempt}"),state,CREATED])?;
        }
        c.execute("INSERT INTO owned_execution_runner(session_id,run_id,state,ended_at_ms,moved_at_ms,movement)
            VALUES('ses-att_replied','run-replied','completed',?1,?1,'result')",[SEAT_QUEUED + 60_000])?;
        c.execute("INSERT INTO owned_execution_pending_send(session_id,send_id,queued_at_ms) VALUES('ses-att_waiting','send-att_waiting',?1)",[SEAT_QUEUED])?;
        Ok(())
    }).unwrap();
}

fn notice_text(notice: &crate::inbox::InboxItem) -> String {
    let wire = serde_json::to_value(&notice.notice).unwrap();
    wire["content"]["text"].as_str().unwrap().to_owned()
}

#[test]
fn capacity_paused_sidekick_stall_names_the_asker_question_and_wait() {
    use crate::sidekick_progress::{SidekickPause, SidekickSessionProgress};

    let (_dir, store) = fixture();
    let asker = "bg_capacity_asker";
    let request = "sk_worker_capacity_wait";
    let question = "Where are runner retries bounded?";
    let tasks = json!([{"explore": format!("{question}\nSecond line of the task")}]).to_string();
    let model = "opencode-go/hy4-flash-free";
    let run_status: Value = serde_json::from_str(include_str!(
        "../../../../test-vectors/thalamus-routing-capacity-v1/run.status.paused.json"
    ))
    .unwrap();
    store.with_board_write_for_test(|c| {
        c.execute("INSERT INTO manager_task(background_task_id,session_id,parent_session_id,agent,substrate,task_state,status_snapshot,first_started_at,started_at,time_created,time_updated)
            VALUES(?1,'asker-session','head','mason','broca','running','running',?2,?2,?2,?2)", params![asker,CREATED + 1])?;
        c.execute("INSERT INTO owned_execution_runner(session_id,run_id,state,moved_at_ms,movement)
            VALUES('reader','sidekick-run','paused',?1,'run_started')", [CREATED])?;
        Ok(())
    }).unwrap();
    store
        .open_sidekick_item(
            request,
            "asker-session",
            Some((&tasks, "/fixture")),
            CREATED,
        )
        .unwrap()
        .unwrap();
    store
        .record_agent_sidekick_request(request, OWNER, "fixture", None, &tasks, CREATED)
        .unwrap();
    store
        .bind_agent_sidekick_task_session(
            request,
            1,
            "reader",
            &json!({"routeKey":model}).to_string(),
        )
        .unwrap();
    store
        .save_sidekick_session_progress(
            request,
            "reader",
            &SidekickSessionProgress {
                pause: Some(SidekickPause {
                    reason: run_status["reason"].as_str().unwrap().into(),
                    awaits: Some(run_status["awaits"].clone()),
                }),
                ..Default::default()
            },
            None,
        )
        .unwrap();

    assert_eq!(
        store
            .scan_owned_execution_stalls(CREATED + QUIET_MS)
            .unwrap(),
        1
    );
    let notice = notices(&store).pop().unwrap();
    let facts = &notice.source["owned_execution"];
    assert_eq!(facts["asker"], asker);
    assert_eq!(facts["question"], question);
    assert_eq!(facts["runner_last_run_state"], "paused");
    assert_eq!(facts["pauses"][0]["reason"], "concurrency_full");
    assert_eq!(facts["pauses"][0]["model"], model);
    assert_eq!(facts["pauses"][0]["awaits"], run_status["awaits"]);
    let text = notice_text(&notice);
    for expected in [
        asker,
        question,
        model,
        "concurrency_full",
        "work(action=\"show\"",
        "can't stop it itself",
        "work(action=\"cancel\"",
    ] {
        assert!(text.contains(expected), "missing {expected:?}: {text}");
    }
    // The asking mason has no work tool, so the notice doesn't offer it one.
    assert!(!text.contains("work(action=\"wait\""), "{text}");
    assert!(!text.contains("Second line of the task"), "{text}");
    assert!(!text.contains("work(action=\"prompt\""), "{text}");
}

#[test]
fn a_reviews_notice_names_the_athena_tool() {
    let (_dir, store) = fixture();
    campaign_with_unadmitted_seat(&store, "ct_review");
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE consult SET consult_kind='verdict' WHERE consult_id='ct_review'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    store
        .scan_owned_execution_stalls(SEAT_QUEUED + QUEUED_MS)
        .unwrap();
    let text = notice_text(&notices(&store).pop().unwrap());
    assert!(
        text.contains("athena(action=\"show\", consult_id=\"ct_review\")"),
        "{text}"
    );
    assert!(!text.contains("work("), "{text}");
}

#[test]
fn a_campaign_seat_whose_message_is_never_admitted_is_named_without_a_run_deadline() {
    let (_dir, store) = fixture();
    campaign_with_unadmitted_seat(&store, "ct_seat");
    assert_eq!(
        store
            .scan_owned_execution_stalls(SEAT_QUEUED + QUEUED_MS)
            .unwrap(),
        1
    );
    let text = notice_text(&notices(&store).pop().unwrap());
    let closing = "Check it with work(action=\"show\", id=\"ct_seat\"), or cancel it with work(action=\"cancel\", id=\"ct_seat\"). It takes work(action=\"prompt\") only while it waits on your answer.";
    assert_eq!(
        text,
        format!("Your spec campaign ct_seat has a seat that hasn't started: att_waiting has waited since 2027-01-15 08:00 UTC for the runner to admit its message, over 5 minutes. It keeps waiting while its runner is expected back, with no time limit. {closing}")
    );
    assert!(!text.contains("work(action=\"prompt\", id="), "{text}");
    assert!(!text.contains("runner reports"), "{text}");
    assert!(!text.contains("looks stalled since"), "{text}");
}

#[test]
fn a_campaign_with_a_pending_owner_ask_keeps_the_prompt_remedy() {
    let (_dir, store) = fixture();
    let id = "ct_owner_ask";
    reviewing_spec_campaign(&store, id);
    assert_eq!(
        store
            .scan_owned_execution_stalls(CREATED + QUIET_MS)
            .unwrap(),
        1
    );
    let text = notice_text(&notices(&store).pop().unwrap());
    assert!(
        text.starts_with(&format!("Your spec campaign {id} looks stalled since ")),
        "{text}"
    );
    assert!(text.ends_with(&next_step(id)), "{text}");
    assert!(!text.contains("runner reports"), "{text}");
}

#[test]
fn a_worker_stall_notice_keeps_its_text() {
    let (_dir, store) = fixture();
    specimen(&store);
    assert_eq!(store.scan_owned_execution_stalls(OBSERVED).unwrap(), 1);
    let text = notice_text(&notices(&store).pop().unwrap());
    assert_eq!(
        text,
        format!("Your worker {TASK} looks stalled since 2027-01-15 08:19 UTC. Its last movement was a tool call at 2027-01-15 08:12 UTC. A message to it has waited without being admitted since 2027-01-15 08:14 UTC, over 5 minutes. The runner reports its last run as interrupted. 3 messages to it are queued and not yet admitted. Check it with work(action=\"show\", id=\"{ITEM}\"), then nudge it with work(action=\"prompt\", id=\"{ITEM}\") or cancel it.")
    );
}

#[cfg(any(test, feature = "test-support"))]
use crate::work_graph_fixtures::spec_test::SeedSpecCampaign as _;

/// A head that cancels a stalled worker, as the stall notice suggests, records
/// the runner's acknowledgement as a `run_cancelled` stamp on the runner row.
/// The next scan must clear the stall quietly, not tell the head its worker is
/// moving again.
#[test]
fn cancelling_a_stalled_worker_is_not_reported_as_moving_again() {
    let (_dir, store) = fixture();
    specimen(&store);
    // The run is active but silent: the `no_movement` stall.
    finish_pending_waits(&store, TOOL + 1);
    store
        .record_owned_run_start(TASK, "silent-run", TOOL + 1)
        .unwrap();
    let stalled = TOOL + 1 + QUIET_MS;
    assert_eq!(store.scan_owned_execution_stalls(stalled).unwrap(), 1);
    let alert = notices(&store).pop().unwrap();
    assert_eq!(alert.source["owned_execution"]["reason"], "no_movement");
    assert_eq!(alert.source["moving_again"], false);

    // The head cancels the worker: the task ends and the runner acknowledges
    // the cancel, which `remember_cancelled_run` records with this call.
    let cancelled = stalled + 60_000;
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE manager_task SET task_state='cancelled',status_snapshot='cancelled' WHERE background_task_id=?1",
                [TASK],
            )
            .map(|_| ())
        })
        .unwrap();
    store
        .mark_owned_run_cancelled(TASK, "silent-run", cancelled)
        .unwrap();
    assert_eq!(store.scan_owned_execution_stalls(cancelled + 1).unwrap(), 0);
    let later = notices(&store)
        .into_iter()
        .skip(1)
        .map(|item| (item.source["moving_again"].clone(), item.notice))
        .collect::<Vec<_>>();
    assert!(
        later.is_empty(),
        "a cancelled worker was reported to its head as moving again: {later:#?}"
    );
    let open_stall = store
        .with_read(|c| {
            c.query_row(
                "SELECT count(*) FROM owned_execution_stall WHERE kind='task' AND execution_id=?1",
                [TASK],
                |r| r.get::<_, i64>(0),
            )
        })
        .unwrap();
    assert_eq!(open_stall, 0, "the ended worker's stall is cleared");
}

/// A live worker whose run was cancelled and has not started another has not
/// moved: the cancel neither clears its stall nor names itself as movement.
#[test]
fn a_cancelled_run_is_not_movement_for_a_live_worker() {
    let (_dir, store) = fixture();
    specimen(&store);
    finish_pending_waits(&store, TOOL + 1);
    store
        .record_owned_run_start(TASK, "silent-run", TOOL + 1)
        .unwrap();
    let stalled = TOOL + 1 + QUIET_MS;
    assert_eq!(store.scan_owned_execution_stalls(stalled).unwrap(), 1);
    store
        .mark_owned_run_cancelled(TASK, "silent-run", stalled + 60_000)
        .unwrap();
    assert_eq!(
        store.scan_owned_execution_stalls(stalled + 60_001).unwrap(),
        0
    );
    let stall = store
        .owned_task_stall(TASK, stalled + 60_001)
        .unwrap()
        .expect("the worker is still stalled");
    assert_eq!(stall.since_ms, stalled);
    assert!(notices(&store)
        .iter()
        .all(|item| item.source["moving_again"] == false));

    let queued = stalled + 60_001;
    let _clock = crate::InjectedClock::set(queued);
    store
        .record_owned_send_receipt(TASK, "queued", true)
        .unwrap();
    assert_eq!(
        store.owned_task_stall(TASK, queued + QUEUED_MS).unwrap(),
        Some(Stall {
            since_ms: queued + QUEUED_MS,
            reason: "queued_send_not_admitted".into(),
        })
    );
}

use super::*;
use crate::{dev_descriptor, open_migrated_for_tests, ScratchDir};

const HOUR: i64 = 3_600_000;
const PAUSED: i64 = 1_800_000_000_000;
const ID: &str = "bg_paused";
const REASON: &str = "Waiting for team's \"build\"\nKeep \\ paths and café exactly. <resume now>";

fn fixture() -> (ScratchDir, AlfonsoCoreStore) {
    let dir = ScratchDir::new("paused-worker-reminder");
    let store = open_migrated_for_tests(&dev_descriptor(
        "paused-worker",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    store.with_board_write_for_test(|c| {
        c.execute("INSERT OR IGNORE INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES('pause-local','local','local')", [])?;
        let machine: String = c.query_row("SELECT machine_id FROM machine_binding WHERE binding_kind='local' LIMIT 1", [], |r| r.get(0))?;
        c.execute("INSERT INTO agent(agent_id, name, tag, role, residence_machine_id, residence_harness, residence_address_json, residence_epoch, residence_state, created_at_ms, updated_at_ms)
            VALUES('owner','owner','fixture','assistant',?1,'opencode','{\"server\":\"server\",\"session\":\"head\",\"version\":1}',0,'live',100,100)", [&machine])?;
        c.execute("INSERT INTO manager_task(background_task_id,parent_session_id,session_id,agent,substrate,description,task_state,status_snapshot,time_created,time_updated)
            VALUES(?1,'head','worker','mason','broca','Held worker title','running','running',?2,?2)", params![ID, PAUSED])?;
        Ok(())
    }).unwrap();
    assert!(store
        .record_task_pause(ID, "head", REASON, None, PAUSED)
        .unwrap());
    (dir, store)
}

fn notices(store: &AlfonsoCoreStore) -> Vec<crate::inbox::InboxItem> {
    let ids = store
        .with_read(|c| {
            c.prepare("SELECT item_id FROM inbox_item WHERE family=?1 ORDER BY insert_seq")?
                .query_map([FAMILY], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()
        })
        .unwrap();
    ids.iter()
        .map(|id| store.inbox_get(id).unwrap().unwrap())
        .collect()
}

#[test]
fn worker_control_reminder_names_operator_pause() {
    let (_dir, store) = fixture();
    store.end_task_pause(ID, "resumed", PAUSED + 1).unwrap();
    assert!(store
        .record_operator_task_pause(ID, "head", REASON, None, PAUSED + 2, None)
        .unwrap());
    assert_eq!(
        store
            .scan_paused_worker_reminders(PAUSED + 3 * HOUR)
            .unwrap(),
        1
    );
    let items = notices(&store);
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].source["paused_worker"]["operator_paused"], true);
    let notice = serde_json::to_string(&items[0].notice).unwrap();
    assert!(notice.contains("the user paused it"), "{notice}");
    assert!(notice.contains("don't resume or cancel it"), "{notice}");
    assert_eq!(
        store
            .scan_paused_worker_reminders(PAUSED + 30 * HOUR)
            .unwrap(),
        0,
        "the user's own pause is mentioned once"
    );
}

fn claim(
    store: &AlfonsoCoreStore,
    item: &crate::inbox::InboxItem,
    now: i64,
) -> crate::inbox::ClaimReply {
    use crate::inbox::{ActivityObservation, ClaimTrigger, InboxClaim};
    store
        .inbox_claim(&InboxClaim {
            target: item.target.clone(),
            candidate_ids: vec![item.item_id.clone()],
            trigger: ClaimTrigger::Wake,
            expected_residence_epoch: 0,
            observation: ActivityObservation {
                boot_id: "pause-test".into(),
                sequence: 1,
                idle: true,
                capabilities: json!({}),
            },
            ride_only_ids: vec![],
            now_ms: now,
        })
        .unwrap()
}

#[test]
fn paused_worker_account_reprobe_guards_the_pause_and_task_version() {
    use prefrontal_core::manager::ManagerTaskStore;
    let (_dir, store) = fixture();
    let owner = store.get_task(ID).unwrap().unwrap();
    assert!(
        !store
            .reprobe_task_account_pause(ID, PAUSED, owner.row_version, "{}", PAUSED + 1)
            .unwrap(),
        "an owner hold cannot be reopened as an account reprobe"
    );
    store.end_task_pause(ID, "resumed", PAUSED + 1).unwrap();
    assert!(store
        .record_task_account_pause(ID, "head", REASON, "account_limit_exhausted", PAUSED + 2)
        .unwrap());
    let task = store.get_task(ID).unwrap().unwrap();
    assert!(
        !store
            .reprobe_task_account_pause(ID, PAUSED + 2, task.row_version - 1, "{}", PAUSED + 3)
            .unwrap(),
        "a stale task snapshot cannot overwrite newer admission progress"
    );
    assert!(store.is_task_paused(ID).unwrap());
    assert!(
        !store
            .release_obsolete_task_account_pause(ID, PAUSED, task.row_version, "{}", PAUSED + 3)
            .unwrap(),
        "a different pause episode cannot be released"
    );
    assert!(store.is_task_paused(ID).unwrap());
}

#[test]
fn a_stop_takes_over_an_automatic_hold_and_keeps_its_messages() {
    use crate::TaskHold;
    use prefrontal_core::manager::ManagerTaskStore;
    for person in [false, true] {
        let (_dir, store) = fixture();
        store.end_task_pause(ID, "resumed", PAUSED + 1).unwrap();
        let opened = PAUSED + 2;
        assert!(store
            .record_task_account_pause(ID, "head", REASON, "account_limit_exhausted", opened)
            .unwrap());
        assert_eq!(
            store.task_hold(ID).unwrap(),
            Some(TaskHold::Automatic { paused_at: opened })
        );
        assert!(store
            .queue_paused_task_message(ID, "steer", "Use the new design.", PAUSED + 3)
            .unwrap());
        let held = store.get_task(ID).unwrap().unwrap();
        let stopped = PAUSED + 4;
        assert!(if person {
            store.record_operator_task_pause(ID, "head", "stop", None, stopped, None)
        } else {
            store.record_task_pause(ID, "head", "stop", None, stopped)
        }
        .unwrap());

        assert_eq!(store.task_hold(ID).unwrap(), Some(TaskHold::Explicit));
        let pause = store.get_task_pause(ID).unwrap().unwrap();
        assert_eq!(
            (
                pause.reason.as_str(),
                pause.paused_at,
                pause.operator_paused
            ),
            ("stop", stopped, person)
        );
        let task = store.get_task(ID).unwrap().unwrap();
        for version in [held.row_version, task.row_version] {
            assert!(
                !store
                    .reprobe_task_account_pause(
                        ID,
                        opened,
                        version,
                        held.progress_json.as_deref().unwrap(),
                        PAUSED + HOUR,
                    )
                    .unwrap(),
                "a free account must not end the stop"
            );
        }
        assert_eq!(
            store.paused_task_messages(ID).unwrap(),
            ["Use the new design."]
        );
        assert!(
            !store
                .record_task_pause(ID, "head", "again", None, PAUSED + 5)
                .unwrap(),
            "a repeated stop changes nothing"
        );
        assert_eq!(
            store.task_paused_total_ms(ID, PAUSED + 10).unwrap(),
            9,
            "taking the hold over must not count its time twice"
        );
    }
}

#[test]
fn paused_worker_reminder_account_reprobes_keep_the_outage_clock() {
    let (_dir, store) = fixture();
    store.end_task_pause(ID, "resumed", PAUSED).unwrap();
    let start = PAUSED + 1;
    let cause = "account_limit_exhausted";
    assert!(store
        .record_task_account_pause(ID, "head", REASON, cause, start)
        .unwrap());
    for cycle in 1..=24 {
        let at = start + cycle * HOUR / 4;
        assert_eq!(store.scan_owned_execution_stalls(at - 1).unwrap(), 0);
        let task = prefrontal_core::manager::ManagerTaskStore::get_task(&store, ID)
            .unwrap()
            .unwrap();
        let pause = store.get_task_pause(ID).unwrap().unwrap();
        let mut progress: serde_json::Value =
            serde_json::from_str(task.progress_json.as_deref().unwrap()).unwrap();
        progress
            .as_object_mut()
            .unwrap()
            .remove("masonAccountPauseAt");
        assert!(store
            .reprobe_task_account_pause(
                ID,
                pause.paused_at,
                task.row_version,
                &progress.to_string(),
                at
            )
            .unwrap());
        assert!(store
            .record_task_account_pause(ID, "head", REASON, cause, at)
            .unwrap());
        assert_eq!(
            notices(&store).len(),
            if cycle <= 8 { 0 } else { 1 },
            "re-pause itself is quiet"
        );
        let due = cycle == 8 || cycle == 24;
        assert_eq!(
            store.scan_owned_execution_stalls(at).unwrap(),
            usize::from(due)
        );
        assert_eq!(
            notices(&store).len(),
            if cycle < 8 {
                0
            } else if cycle < 24 {
                1
            } else {
                2
            }
        );
    }
    let changed = start + 6 * HOUR + 1;
    let task = prefrontal_core::manager::ManagerTaskStore::get_task(&store, ID)
        .unwrap()
        .unwrap();
    let pause = store.get_task_pause(ID).unwrap().unwrap();
    assert!(store
        .reprobe_task_account_pause(
            ID,
            pause.paused_at,
            task.row_version,
            task.progress_json.as_deref().unwrap(),
            changed
        )
        .unwrap());
    assert!(store
        .record_task_account_pause(ID, "head", REASON, "accounts_blocked", changed)
        .unwrap());
    assert_eq!(
        store
            .scan_owned_execution_stalls(changed + 2 * HOUR - 1)
            .unwrap(),
        0
    );
    assert_eq!(
        store
            .scan_owned_execution_stalls(changed + 2 * HOUR)
            .unwrap(),
        1,
        "a different cause starts a new reminder clock"
    );
}

#[test]
fn paused_worker_reminder_first_at_two_hours_then_every_four_hours() {
    let (_dir, store) = fixture();
    let changes = store.with_conn(|c| Ok(c.total_changes())).unwrap();
    assert_eq!(
        store
            .scan_owned_execution_stalls(PAUSED + 2 * HOUR - 1)
            .unwrap(),
        0
    );
    assert_eq!(store.with_conn(|c| Ok(c.total_changes())).unwrap(), changes);
    assert_eq!(
        store
            .scan_owned_execution_stalls(PAUSED + 2 * HOUR)
            .unwrap(),
        1
    );
    assert_eq!(
        store
            .scan_owned_execution_stalls(PAUSED + 2 * HOUR)
            .unwrap(),
        0
    );
    assert_eq!(
        store
            .scan_owned_execution_stalls(PAUSED + 6 * HOUR - 1)
            .unwrap(),
        0
    );
    assert_eq!(
        store
            .scan_owned_execution_stalls(PAUSED + 6 * HOUR)
            .unwrap(),
        1
    );
    assert_eq!(
        store
            .scan_owned_execution_stalls(PAUSED + 10 * HOUR - 1)
            .unwrap(),
        0
    );
    assert_eq!(
        store
            .scan_owned_execution_stalls(PAUSED + 10 * HOUR)
            .unwrap(),
        1
    );
    assert_eq!(notices(&store).len(), 3);
}

#[test]
fn paused_worker_reminder_quotes_the_exact_reason_and_wakes_owner_through_dnd() {
    let (_dir, store) = fixture();
    store
        .scan_owned_execution_stalls(PAUSED + 2 * HOUR)
        .unwrap();
    let notice = notices(&store).pop().unwrap();
    assert_eq!(notice.target, InboxTarget::Head("owner".into()));
    assert!(notice.passes_dnd(crate::inbox::DndHold::AgentSelf));
    assert_eq!(notice.notice.attention, Attention::Wake);
    assert_eq!(notice.source["paused_worker"]["reason"], REASON);
    assert_eq!(notice.source["paused_worker"]["paused_for_ms"], 7_200_000);
    let wire = serde_json::to_value(&notice.notice).unwrap();
    let text = wire["content"]["text"].as_str().unwrap();
    assert!(
        text.starts_with(
            "Paused work \"Held worker title\" (bg_paused) has been paused for 2 hours."
        ),
        "{text}"
    );
    let quoted = text
        .split_once("this reason (quoted): ")
        .unwrap()
        .1
        .split_once(". Run ")
        .unwrap()
        .0;
    assert_eq!(serde_json::from_str::<String>(quoted).unwrap(), REASON);
    assert!(
        text.contains("work(action=\"resume\", id=\"bg_paused\") to continue"),
        "{text}"
    );
    assert!(
        text.contains("work(action=\"cancel\", id=\"bg_paused\")"),
        "{text}"
    );
    assert!(matches!(
        claim(&store, &notice, PAUSED + 2 * HOUR),
        crate::inbox::ClaimReply::Claimed(_)
    ));
}

#[test]
fn paused_for_rounds_to_tenths_and_names_the_unit() {
    assert_eq!(paused_for(2 * HOUR), "2 hours");
    assert_eq!(paused_for(HOUR), "1 hour");
    assert_eq!(paused_for(6 * HOUR + HOUR / 2), "6.5 hours");
    assert_eq!(paused_for(2 * HOUR + 179_999), "2 hours");
    assert_eq!(paused_for(2 * HOUR + 180_000), "2.1 hours");
}

#[test]
fn paused_worker_reminder_stops_on_resume_cancel_or_finish() {
    for outcome in [
        "resumed",
        "cancelled",
        "completed",
        "finalized",
        "execution_terminal",
    ] {
        let (_dir, store) = fixture();
        assert_eq!(
            store
                .scan_paused_worker_reminders(PAUSED + 2 * HOUR)
                .unwrap(),
            1
        );
        match outcome {
            "resumed" => store.complete_task_resume(ID, PAUSED + 3 * HOUR).unwrap(),
            "cancelled" => store.end_task_pause(ID, "cancelled", PAUSED + 3 * HOUR).unwrap(),
            "completed" => store.with_conn(|c| {
                c.execute("UPDATE manager_task SET task_state='completed',status_snapshot='completed' WHERE background_task_id=?1", [ID])?;
                Ok(())
            }).unwrap(),
            "finalized" => store.with_conn(|c| {
                c.execute("UPDATE manager_task SET finalized_at=?2 WHERE background_task_id=?1", params![ID, PAUSED + 3 * HOUR])?;
                Ok(())
            }).unwrap(),
            _ => store.with_conn(|c| {
                c.execute("INSERT INTO work_items(id,type,title,status,created_by,created_at,updated_at) VALUES('wi_finished','task','Finished','done','head',?1,?1)", [PAUSED])?;
                c.execute("INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at,terminal_state) VALUES('wex_finished','wi_finished',?1,?2,'settled')", params![ID,PAUSED])?;
                Ok(())
            }).unwrap(),
        }
        assert_eq!(
            store
                .scan_paused_worker_reminders(PAUSED + 6 * HOUR)
                .unwrap(),
            0,
            "{outcome}"
        );
        assert_eq!(notices(&store).len(), 1, "{outcome}");
        let pending = notices(&store).pop().unwrap();
        assert_eq!(
            claim(&store, &pending, PAUSED + 6 * HOUR),
            crate::inbox::ClaimReply::NothingClaimable,
            "{outcome}"
        );
        assert_eq!(
            store
                .inbox_get(&pending.item_id)
                .unwrap()
                .unwrap()
                .retired_reason
                .as_deref(),
            Some("obsolete"),
            "{outcome}"
        );
    }
}

#[test]
fn paused_worker_reminder_repause_starts_a_fresh_clock() {
    let (_dir, store) = fixture();
    assert_eq!(
        store
            .scan_paused_worker_reminders(PAUSED + 2 * HOUR)
            .unwrap(),
        1
    );
    store.complete_task_resume(ID, PAUSED + 3 * HOUR).unwrap();
    let again = PAUSED + 4 * HOUR;
    assert!(store
        .record_task_pause(ID, "head", "new hold", None, again)
        .unwrap());
    let old = notices(&store).pop().unwrap();
    assert_eq!(
        claim(&store, &old, again),
        crate::inbox::ClaimReply::NothingClaimable
    );
    // Retrying pause must not reset the accepted episode or replace its reason.
    assert!(!store
        .record_task_pause(ID, "head", "retry", None, again + HOUR)
        .unwrap());
    assert_eq!(
        store
            .scan_paused_worker_reminders(again + 2 * HOUR - 1)
            .unwrap(),
        0
    );
    assert_eq!(
        store
            .scan_paused_worker_reminders(again + 2 * HOUR)
            .unwrap(),
        1
    );
    let sent = notices(&store);
    assert_eq!(sent.len(), 2);
    assert_eq!(sent[1].source["paused_worker"]["reason"], "new hold");
}

#[test]
fn paused_worker_reminder_restart_preserves_first_and_repeat_deadlines() {
    let (dir, store) = fixture();
    assert_eq!(
        store.scan_paused_worker_reminders(PAUSED + HOUR).unwrap(),
        0
    );
    drop(store);
    let reopen = || {
        AlfonsoCoreStore::open(&dev_descriptor(
            "paused-worker",
            dir.join("store.db").to_string_lossy(),
        ))
        .unwrap()
    };
    let store = reopen();
    assert_eq!(
        store
            .scan_paused_worker_reminders(PAUSED + 2 * HOUR)
            .unwrap(),
        1
    );
    drop(store);
    let store = reopen();
    assert_eq!(
        store
            .scan_paused_worker_reminders(PAUSED + 2 * HOUR + 1)
            .unwrap(),
        0
    );
    assert_eq!(
        store
            .scan_paused_worker_reminders(PAUSED + 6 * HOUR - 1)
            .unwrap(),
        0
    );
    drop(store);
    let store = reopen();
    assert_eq!(
        store
            .scan_paused_worker_reminders(PAUSED + 7 * HOUR)
            .unwrap(),
        1
    );
    assert_eq!(
        store
            .scan_paused_worker_reminders(PAUSED + 11 * HOUR - 1)
            .unwrap(),
        0
    );
    assert_eq!(notices(&store).len(), 2);
}

#[test]
fn paused_worker_reminder_candidate_query_uses_due_index_not_task_history() {
    let (_dir, store) = fixture();
    let plan = store
        .with_read(|c| {
            c.prepare(&format!("EXPLAIN QUERY PLAN {CANDIDATES}"))?
                .query_map(params![PAUSED + 2 * HOUR, Option::<&str>::None], |r| {
                    r.get::<_, String>(3)
                })?
                .collect::<rusqlite::Result<Vec<_>>>()
        })
        .unwrap()
        .join("\n");
    assert!(
        plan.contains("SEARCH p USING INDEX manager_task_pause_reminder_due (<expr><?)"),
        "{plan}"
    );
    assert!(!plan.contains("SCAN t"), "{plan}");
}

fn campaign_slice(store: &AlfonsoCoreStore) {
    store.with_board_write_for_test(|c| {

        c.execute("INSERT INTO agent(agent_id,name,tag,role,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms)
            SELECT 'campaign-owner','campaign-owner','fixture','assistant',residence_machine_id,'pi','{\"server\":\"server\",\"session\":\"campaign-head\",\"version\":1}',0,'live',100,100 FROM agent WHERE agent_id='owner'", [])?;
            c.execute("INSERT INTO consult(consult_id,consult_kind,caller_kind,caller_session,caller_directory,prompt_json,resolved_scope_json,phase,phase_epoch,round,created_at,updated_at,caller_origin_dir,caller_project_id,caller_project_id_provisional)
                VALUES('campaign','spec','primary','campaign-head','/fixture','{}','{}','dispatch',0,-1,?1,?1,'/fixture','project_fixture',0)", [PAUSED])?;
        c.execute("INSERT INTO work_items(id,type,title,status,created_by,created_at,updated_at,campaign_id,campaign_role)
            VALUES('wi_slice','task','Campaign slice title','in_progress','head',?1,?1,'campaign','s1')", [PAUSED])?;
        c.execute("INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at) VALUES('wex_slice','wi_slice',?1,?2)", params![ID,PAUSED])?;
        let direct_owner: String = c.query_row("SELECT agent_id FROM work_owner WHERE kind='task' AND id=?1", [ID], |r| r.get(0))?;
        assert_eq!(direct_owner, "owner");
        Ok(())
    }).unwrap();
}

#[test]
fn paused_worker_reminder_campaign_slice_targets_campaign_owner_not_controller() {
    for _ in [()] {
        let (_dir, store) = fixture();
        campaign_slice(&store);
        assert_eq!(
            store
                .scan_owned_execution_stalls(PAUSED + 2 * HOUR)
                .unwrap(),
            1
        );
        let notice = notices(&store).pop().unwrap();
        assert_eq!(notice.target, InboxTarget::Head("campaign-owner".into()));
        assert_eq!(notice.source["paused_worker"]["work_item_id"], "wi_slice");
        assert_eq!(
            notice.source["paused_worker"]["title"],
            "Campaign slice title"
        );
        let wire = serde_json::to_value(&notice.notice).unwrap();
        let text = wire["content"]["text"].as_str().unwrap();
        assert!(
            text.contains("work(action=\"resume\", id=\"wi_slice\")"),
            "{text}"
        );
        assert!(
            text.contains("work(action=\"cancel\", id=\"wi_slice\")"),
            "{text}"
        );
    }
}

#[test]
fn campaign_slice_stall_targets_campaign_owner_not_controller() {
    for _ in [()] {
        let (_dir, store) = fixture();
        campaign_slice(&store);
        let resumed = PAUSED + HOUR;
        store.complete_task_resume(ID, resumed).unwrap();
        assert_eq!(
            store
                .scan_owned_execution_stalls(resumed + QUIET_MS)
                .unwrap(),
            1
        );
        let notice = notices(&store).pop().unwrap();
        assert_eq!(notice.target, InboxTarget::Head("campaign-owner".into()));
        assert_eq!(notice.source["owned_execution"]["work_item_id"], "wi_slice");
    }
}

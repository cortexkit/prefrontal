use prefrontal_core::consult::ConsultStore;
use rusqlite::params;
use serde_json::{json, Value};

use super::panel_records::PanelRetention;
use crate::{dev_descriptor, open_migrated_for_tests, AlfonsoCoreStore, ScratchDir};

const DAY: i64 = 86_400_000;
const NOW: i64 = 100 * DAY;
const CUTOFF: i64 = NOW - 14 * DAY;

fn store(scratch: &ScratchDir) -> AlfonsoCoreStore {
    open_migrated_for_tests(&dev_descriptor(
        "ended-panel-shortfalls",
        scratch.path().join("store.db").to_string_lossy(),
    ))
    .unwrap()
}

fn shortfall() -> Value {
    json!({"code":"size_reduced", "requested":2, "seated":1, "detail":{"message":"Test refusal", "causes":[
        {"model":"lab/omitted", "reason":"below_iq_floor", "detail":"diagnostic".repeat(128)},
        {"model":"lab/other", "reason":"below_iq_floor"},
        {"model":"lab/seated:high", "reason":"below_iq_floor"},
        {"model":"lab/spare", "reason":"family_duplicate"},
        {"model":"lab/named", "reason":"excluded"},
        {"model":"lab/specific-pin", "reason":"missing_fact"},
        {"model":"lab/organization/prior-seat:high", "reason":"below_iq_floor"},
        {"model":"lab/cold", "reason":"unavailable", "reset_at_ms":NOW + DAY},
        {"model":"lab/window", "reason":"package_too_large", "detail":{"budget_tokens":23}},
    ]}})
}

fn seed(
    conn: &rusqlite::Connection,
    id: &str,
    phase: &str,
    ended_at: i64,
    refired_from: Option<&str>,
) -> rusqlite::Result<()> {
    let prompt = json!({"prompt":"Try lab/named", "refiredFrom":refired_from}).to_string();
    conn.execute(
        "INSERT INTO consult (consult_id,consult_kind,caller_kind,caller_directory,prompt_json,
         resolved_scope_json,phase,created_at,updated_at,caller_origin_dir,caller_project_id,
         caller_project_id_provisional,available_models_json,round)
         VALUES (?1,'spec','test','/tmp',?2,'{}',?3,1,?4,'/tmp','fixture-project',0,'[\"lab/specific-pin\"]',0)",
        params![id, prompt, phase, ended_at],
    )?;
    conn.execute(
        "INSERT INTO campaign(campaign_id,phase,created_at,updated_at,refired_from) VALUES (?1,?2,1,?3,?4)",
        params![id, phase, ended_at, refired_from],
    )?;
    conn.execute(
        "INSERT INTO consult_terminal_tombstone VALUES (?1,'done','test',?2,?2)",
        params![id, ended_at],
    )?;
    let mut shortfall = shortfall();
    let record = json!({"request":{"class":"audit"},
        "answer":{"panel_id":"panel","shortfall":shortfall,"seats":[]},
        "history":[{"seat":{"answer":{"route":{"model":"organization/prior-seat"}}}}]});
    let panel = json!([{"routeKey":"lab/seated","promptParams":{
        "panel_id":"panel", "panel_slot":0, "routing_answer":{"decision_id":"seated"},
        "panel_record":record,
    }}, null]);
    let detail = shortfall["detail"].clone();
    shortfall["causes"] = json!([detail["causes"][0], detail["causes"][1],
        {"source":"routing_shortfall","slot":"slot1","reason":"size_reduced","detail":detail},
        {"slot":"slot0","attemptId":"lost","model":"lab/lost","reason":"member_died"}]);
    conn.execute(
        "INSERT INTO panel_round (consult_id,round,panel_json,runner_up_json,admission_snapshot_ref,
         evidence_watermark,created_at,shortfall_json,selection_meta_json)
         VALUES (?1,0,?2,'[{\"routeKey\":\"lab/spare\"}]','a',0,1,?3,?4)",
        params![id, panel.to_string(), shortfall.to_string(), json!({"topK":1,"routing_v1_panel":record}).to_string()],
    )?;
    Ok(())
}

#[test]
fn panel_retention_keeps_seats_replacements_and_decision_causes_in_finished_readers() {
    let scratch = ScratchDir::new("ended-panel-readers");
    let store = store(&scratch);
    store
        .with_conn(|conn| seed(conn, "ended", "done", DAY, None))
        .unwrap();
    let read = || store.list_panel_rounds("ended").unwrap().remove(0);
    let before = read();
    // Use the ordinary consult-child pass, not the raw-attempt retention cutoff.
    store.prune_spec_rounds(NOW, 14, 10).unwrap();
    let after = read();
    assert_eq!(before.runner_up_json, after.runner_up_json);
    assert_eq!(before.admission_snapshot_ref, after.admission_snapshot_ref);
    let before_panel: Value = serde_json::from_str(&before.panel_json).unwrap();
    let after_panel: Value = serde_json::from_str(&after.panel_json).unwrap();
    let after_meta: Value =
        serde_json::from_str(after.selection_meta_json.as_deref().unwrap()).unwrap();
    let after_shortfall: Value =
        serde_json::from_str(after.shortfall_json.as_deref().unwrap()).unwrap();
    assert_eq!(after_panel[0]["routeKey"], before_panel[0]["routeKey"]);
    assert_eq!(
        after_panel[0]["promptParams"]["routing_answer"],
        before_panel[0]["promptParams"]["routing_answer"]
    );
    assert!(after_panel[1].is_null());
    assert_eq!(after_meta["topK"], 1);
    let record = &after_meta["routing_v1_panel"];
    assert_eq!(
        record["history"],
        before_panel[0]["promptParams"]["panel_record"]["history"]
    );
    assert_eq!(*record, after_panel[0]["promptParams"]["panel_record"]);
    assert_eq!(after_shortfall["code"], "size_reduced");
    assert_eq!(after_shortfall["causes"][1]["attemptId"], "lost");
    for detail in [
        &record["answer"]["shortfall"]["detail"],
        &after_shortfall["detail"],
        &after_shortfall["causes"][0]["detail"],
    ] {
        assert_eq!(
            detail["candidateSummary"],
            json!({"total":9,"omittedByReason":{"below_iq_floor":2}})
        );
        assert_eq!(
            detail["causes"].as_array().unwrap().as_slice(),
            &shortfall()["detail"]["causes"].as_array().unwrap()[2..]
        );
    }
    let shown = store
        .work_show_campaign("ended")
        .unwrap()
        .unwrap()
        .round_zero
        .unwrap();
    assert_eq!(shown.panel_json, after.panel_json);
    assert_eq!(shown.selection_meta_json, after.selection_meta_json);
    let snapshot = store.get_consult_snapshot("ended").unwrap().unwrap();
    let app = store.spec_status_panel(&snapshot.consult).unwrap().unwrap();
    assert_eq!(app.shortfall_json, after.shortfall_json);
    assert_eq!(
        snapshot.panel_round.unwrap().runner_up_json,
        before.runner_up_json
    );
}

#[test]
fn panel_retention_leaves_unfinished_reopened_refired_and_undelivered_rows_whole() {
    let scratch = ScratchDir::new("guarded-panel-shortfalls");
    let store = store(&scratch);
    store.with_conn(|conn| {
        let tx = conn.unchecked_transaction()?;
        seed(&tx, "live", "fanout", DAY, None)?;
        seed(&tx, "source", "done", DAY, None)?;
        seed(&tx, "successor", "fanout", NOW, Some("source"))?;
        seed(&tx, "partial", "done", DAY, None)?;
        tx.execute("UPDATE consult SET terminal_reason='partial' WHERE consult_id='partial'", [])?;
        seed(&tx, "on-hold", "done", DAY, None)?;
        tx.execute("INSERT INTO consult_pause(pause_id,consult_id,paused_at,paused_by,reason)
                    VALUES('p','on-hold',1,'head','paused')", [])?;
        seed(&tx, "undelivered", "done", DAY, None)?;
        tx.execute("INSERT INTO inbox_item(item_id,principal,delegated_source,target_kind,target_id,
              family,source_json,idempotency_key,notice_json,attention,deliver_after_ms,created_at_ms)
             VALUES('notice','core','consult_completion','head','owner','consult_completion',
              '{\"consult_id\":\"undelivered\"}','k','{}','wake',1,1)", [])?;
        seed(&tx, "young", "done", CUTOFF + 1, None)?;
        tx.commit()
    }).unwrap();
    let read = || {
        [
            "live",
            "source",
            "successor",
            "partial",
            "on-hold",
            "undelivered",
            "young",
        ]
        .map(|id| store.list_panel_rounds(id).unwrap().remove(0))
    };
    let before = read();
    assert_eq!(
        store.compact_ended_panel_shortfalls(NOW, CUTOFF).unwrap(),
        PanelRetention {
            compacted: 0,
            // Not "source" and "partial": they stay whole for good.
            guarded: 3
        }
    );
    for (before, after) in before.into_iter().zip(read()) {
        assert_eq!(before.panel_json, after.panel_json);
        assert_eq!(before.runner_up_json, after.runner_up_json);
        assert_eq!(before.shortfall_json, after.shortfall_json);
        assert_eq!(before.selection_meta_json, after.selection_meta_json);
    }
}

#[test]
fn panel_retention_retries_delayed_notices_without_delaying_new_rounds() {
    let scratch = ScratchDir::new("retry-panel-shortfalls");
    let db = store(&scratch);
    db.with_conn(|conn| {
        let tx = conn.unchecked_transaction()?;
        for i in 0..11 {
            let id = format!("ct_{i:02}");
            seed(&tx, &id, "done", DAY, None)?;
            tx.execute(
                "INSERT INTO inbox_item(item_id,principal,delegated_source,target_kind,target_id,
                   family,source_json,idempotency_key,notice_json,attention,deliver_after_ms,created_at_ms)
                 VALUES(?1,'core','consult_completion','head','owner','consult_completion',
                   json_object('consult_id',?1),?1,'{}','wake',1,1)",
                [&id],
            )?;
        }
        // The old cursor already passed these rounds before their notices landed.
        tx.execute(
            "INSERT INTO module_config (key,value_json,updated_at) VALUES
               ('ended_panel_shortfall_floor',?1,?2)",
            params![json!([DAY, "ct_09", 0]).to_string(), NOW],
        )?;
        seed(&tx, "new", "done", 2 * DAY, None)?;
        seed(&tx, "new-plan", "done", 2 * DAY, Some("old-plan"))?;
        seed(&tx, "old-plan", "done", 2 * DAY, None)?;
        tx.commit()
    }).unwrap();
    let bytes = |db: &AlfonsoCoreStore, id| db.list_panel_rounds(id).unwrap()[0].panel_json.len();
    let before_new = bytes(&db, "new");
    let before_delayed = bytes(&db, "ct_10");
    let before_old = bytes(&db, "ct_00");
    let pass = |db: &AlfonsoCoreStore| db.compact_ended_panel_shortfalls(NOW, CUTOFF).unwrap();
    assert_eq!(pass(&db).compacted, 2);
    assert!(
        bytes(&db, "new") < before_new,
        "the replay delayed fresh compaction"
    );
    assert_eq!(bytes(&db, "ct_10"), before_delayed);
    assert_eq!(bytes(&db, "ct_00"), before_old);
    db.with_conn(|conn| {
        conn.execute(
            "UPDATE inbox_item SET state='landed' WHERE item_id IN ('ct_00','ct_10')",
            [],
        )
    })
    .unwrap();
    drop(db);

    let reopened = store(&scratch);
    for _ in 0..3 {
        pass(&reopened);
    }
    assert!(
        bytes(&reopened, "ct_10") < before_delayed,
        "forward skip was lost on restart"
    );
    assert!(
        bytes(&reopened, "ct_00") < before_old,
        "old skipped round was never revisited"
    );
    assert_eq!(bytes(&reopened, "ct_01"), before_old);
    let waiting: i64 = reopened
        .with_conn(|conn| {
            conn.query_row(
                "SELECT count(*) FROM module_config WHERE key LIKE 'ended_panel_shortfall_retry:%'",
                [],
                |row| row.get(0),
            )
        })
        .unwrap();
    assert_eq!(
        waiting, 9,
        "a plan that was started again waits for nothing"
    );
}

#[test]
fn panel_retention_pages_ten_rounds_and_never_takes_the_writer_at_end() {
    let scratch = ScratchDir::new("panel-shortfall-floor");
    let store = store(&scratch);
    store
        .with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            for i in 0..11 {
                seed(&tx, &format!("ct_{i:02}"), "done", DAY, None)?;
            }
            tx.commit()
        })
        .unwrap();
    let pass = || store.compact_ended_panel_shortfalls(NOW, CUTOFF).unwrap();
    assert_eq!(pass().compacted, 10);
    assert_eq!(pass().compacted, 1);
    let writes = store.writer_access_call_count();
    assert_eq!(pass(), PanelRetention::default());
    assert_eq!(store.writer_access_call_count(), writes);
}

#[test]
fn panel_retention_query_plans_seek_keys_without_statistics() {
    let scratch = ScratchDir::new("panel-shortfall-explain");
    let store = store(&scratch);
    store
        .with_conn(|conn| {
            conn.execute_batch(include_str!(
                "../startup_indexes/838_inbox_undelivered_state_index.sql"
            ))
        })
        .unwrap();
    let plans = store.with_read(super::panel_records::query_plans).unwrap();
    assert!(
        plans[0].contains("SEARCH t USING COVERING INDEX idx_consult_terminal_tombstone_retention"),
        "{plans:#?}"
    );
    assert!(
        plans[0].contains("SEARCH p USING COVERING INDEX sqlite_autoindex_panel_round_1"),
        "{plans:#?}"
    );
    for (plan, indexes) in plans[1..].iter().zip([
        &[
            "consult_live_refired_from_idx",
            "idx_campaign_refired_from",
            "idx_llm_attempt_consult_recovery",
            "inbox_item_source_key",
            "inbox_item_undelivered_state_idx",
        ][..],
        &[
            "sqlite_autoindex_panel_round_1",
            "sqlite_autoindex_consult_1",
        ][..],
        &["sqlite_autoindex_panel_round_1"][..],
    ]) {
        assert!(
            !plan.lines().any(|step| step.starts_with("SCAN ")),
            "{plan}"
        );
        assert!(indexes.iter().all(|index| plan.contains(index)), "{plan}");
    }
}

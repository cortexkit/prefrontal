use super::*;
use crate::{dev_descriptor, open_migrated_for_tests, ScratchDir};
use prefrontal_core::manager::ManagerTaskStore;
use serde_json::json;

fn fixture() -> (ScratchDir, AlfonsoCoreStore, Connection) {
    let dir = ScratchDir::new("work-score-attribution");
    let path = dir.path().join("store.sqlite");
    let store = open_migrated_for_tests(&dev_descriptor(
        "work-score-report-test",
        path.to_string_lossy(),
    ))
    .unwrap();
    let conn = Connection::open(path).unwrap();
    (dir, store, conn)
}

fn model(name: &str) -> Value {
    json!({"provider":"p","model":name,"variant":"high"})
}

fn seed_head(conn: &Connection, agent: &str, session: &str, accepted: &str) {
    let plan = json!({"model":model(accepted)}).to_string();
    conn.execute("INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,project_root,model_json,plan_json,plan_identity,host_started_at_ms,created_at_ms,updated_at_ms)
        VALUES(?1,'runner','opencode',?2,'/repo','{}',?3,'latest',100,90,200)", params![agent, session, plan]).unwrap();
}

fn seed_plan(
    conn: &Connection,
    agent: &str,
    generation: i64,
    requested_at: Option<i64>,
    name: &str,
    outcome: &str,
    applied: Option<i64>,
) {
    let key = format!("{agent}:{generation}");
    let body = serde_json::to_vec(&json!({"model":model(name),"composition":generation})).unwrap();
    conn.execute(
        "INSERT INTO runner_head_plan(content_key,plan_identity,body,bundle_slots)
                  VALUES(?1,?1,?2,'[]')",
        params![key, body],
    )
    .unwrap();
    let mut effects = json!({"reply":{"accepted_generation":generation,
        "pending":{"generation":generation,"policy":"on_prefix_rebuild"},
        "run_in_progress":true,"applies_from_next_run":false}});
    if let Some(applied) = applied {
        effects["reply"]["baseline"] = json!({"applied_generation":applied});
    }
    conn.execute("INSERT INTO runner_head_journal(agent_id,generation,plan_key,plan_identity,outcome,requested_at_ms,effects_json,immediate)
                  VALUES(?1,?2,?3,?3,?4,?5,?6,0)", params![agent, generation, key, outcome, requested_at, effects.to_string()]).unwrap();
}

fn decoded(raw: Option<String>) -> Option<Value> {
    raw.map(|raw| serde_json::from_str(&raw).unwrap())
}

#[test]
fn work_score_report_live_binding_uses_applied_plan_or_reports_unknown() {
    let (_dir, _store, conn) = fixture();
    seed_head(&conn, "reviewer", "reviewer-session", "accepted-b");
    seed_plan(&conn, "reviewer", 0, None, "launch", "accepted", None);
    seed_plan(
        &conn,
        "reviewer",
        1,
        Some(120),
        "applied-a",
        "accepted",
        Some(1),
    );
    seed_plan(
        &conn,
        "reviewer",
        2,
        Some(140),
        "accepted-b",
        "accepted",
        Some(1),
    );
    conn.execute("INSERT INTO runner_head_state(agent_id,baseline_applied,baseline_accepted,applied_ref,state_json)
                  VALUES('reviewer',1,2,0,'{}')", []).unwrap();
    let current = || decoded(scorer_binding(&conn, Some("reviewer")).unwrap());
    assert_eq!(
        current(),
        Some(model("applied-a")),
        "accepted does not mean applied"
    );
    conn.execute(
        "UPDATE runner_head_state SET baseline_applied=2 WHERE agent_id='reviewer'",
        [],
    )
    .unwrap();
    assert_eq!(
        current(),
        Some(model("accepted-b")),
        "the applied generation can advance"
    );
    conn.execute(
        "DELETE FROM runner_head_plan WHERE content_key='reviewer:2'",
        [],
    )
    .unwrap();
    assert_eq!(
        current(),
        None,
        "do not fall back when the observed applied plan is missing"
    );
    conn.execute(
        "UPDATE runner_head_binding SET plan_identity='reviewer:2' WHERE agent_id='reviewer'",
        [],
    )
    .unwrap();
    assert_eq!(
        current(),
        Some(model("accepted-b")),
        "the same plan identity can prove the applied model"
    );
}

#[test]
fn work_score_report_history_uses_launch_and_only_applied_plan_evidence() {
    let (_dir, _store, conn) = fixture();
    seed_head(&conn, "reviewer", "reviewer-session", "current");
    seed_plan(&conn, "reviewer", 0, None, "launch", "accepted", None);
    seed_plan(&conn, "reviewer", 1, Some(110), "launch", "accepted", None);
    seed_plan(
        &conn,
        "reviewer",
        2,
        Some(120),
        "accepted-b",
        "accepted",
        Some(0),
    );
    seed_plan(
        &conn,
        "reviewer",
        3,
        Some(140),
        "applied-c",
        "accepted",
        Some(2),
    );
    seed_plan(
        &conn,
        "reviewer",
        4,
        Some(170),
        "refused-d",
        "refused",
        None,
    );
    seed_plan(
        &conn,
        "reviewer",
        5,
        Some(190),
        "applied-c",
        "accepted",
        Some(3),
    );
    seed_plan(
        &conn,
        "reviewer",
        6,
        Some(210),
        "refused-f",
        "refused",
        None,
    );
    let at = |at| decoded(historical_model(&conn, "reviewer", at).unwrap());
    assert_eq!(
        at(99),
        None,
        "a launch plan was not applied before the binding started"
    );
    assert_eq!(
        at(100),
        Some(model("launch")),
        "generation zero has no journal request timestamp"
    );
    assert_eq!(
        at(119),
        Some(model("launch")),
        "different plan compositions do not create a gap if the model and effort are the same"
    );
    assert_eq!(
        at(139),
        None,
        "an accepted model change does not prove which model was active later"
    );
    assert_eq!(
        at(140),
        Some(model("accepted-b")),
        "a reply can prove a previous generation applied at the score time"
    );
    assert_eq!(
        at(180),
        None,
        "the latest explicit observation does not resolve a later ambiguous score"
    );
    assert_eq!(
        at(215),
        Some(model("applied-c")),
        "a refused request did not switch the model"
    );
    conn.execute(
        "DELETE FROM runner_head_plan WHERE content_key='reviewer:3'",
        [],
    )
    .unwrap();
    assert_eq!(
        at(215),
        None,
        "no older model can substitute for the known applied but pruned plan"
    );
}

#[test]
fn work_score_report_backfill_uses_the_latest_correction_session_and_time() {
    let (_dir, store, conn) = fixture();
    seed_head(&conn, "original", "first-session", "original-current");
    seed_head(
        &conn,
        "corrector",
        "correction-session",
        "corrector-current",
    );
    seed_plan(
        &conn,
        "original",
        1,
        Some(130),
        "original-a",
        "accepted",
        Some(1),
    );
    seed_plan(
        &conn,
        "corrector",
        1,
        Some(180),
        "correction-b",
        "accepted",
        Some(1),
    );
    seed_plan(
        &conn,
        "corrector",
        2,
        Some(210),
        "correction-later",
        "accepted",
        Some(2),
    );
    conn.execute_batch("INSERT INTO work_items(id,type,title,created_at,updated_at) VALUES
        ('wi_rescored','task','rescored delivery',1,1),('wi_no_evaluator','task','no evaluator',1,1);
        INSERT INTO manager_task_evaluation(background_task_id,outcome,work_quality,evaluator_session_id,created_at) VALUES
        ('bg_rescored','finalized',62,'first-session',150),('bg_no_evaluator','finalized',71,NULL,150);
        INSERT INTO work_score_correction(idempotency_key,item_id,background_task_id,old_score,new_score,reason,corrected_by,corrected_at) VALUES
        ('earlier','wi_rescored','bg_rescored',80,70,'first correction','first-session',220),
        ('latest','wi_rescored','bg_rescored',70,62,'second correction','correction-session',200),
        ('no-original','wi_no_evaluator','bg_no_evaluator',80,71,'later owner','correction-session',200);").unwrap();
    for _ in 0..2 {
        if !store.backfill_work_score_scorers().unwrap() {
            break;
        }
    }
    assert!(!store.backfill_work_score_scorers().unwrap());
    for (task, quality, original) in [
        ("bg_rescored", 62, Some("first-session")),
        ("bg_no_evaluator", 71, None),
    ] {
        let (agent, selection): (Option<String>, Option<String>) = conn.query_row(
            "SELECT scorer_agent_id,scorer_model_json FROM manager_task_evaluation WHERE background_task_id=?1",
            [task], |row| Ok((row.get(0)?, row.get(1)?)),
        ).unwrap();
        assert_eq!(
            agent.as_deref(),
            Some("corrector"),
            "the current score came from the last correction write, even if the clock moved back"
        );
        assert_eq!(
            decoded(selection),
            Some(model("correction-b")),
            "attribute at correction time, not the original evaluation time or current model"
        );
        let saved = store.get_evaluation(task).unwrap().unwrap();
        assert_eq!(saved.work_quality, Some(quality));
        assert_eq!(saved.evaluator_session_id.as_deref(), original);
        assert_eq!(saved.created_at, 150);
    }
}

#[test]
fn work_score_report_settle_replaces_missing_worker_model_with_known_model() {
    use prefrontal_core::work_graph::store::WorkGraphStore;
    let task = "bg_refresh_evaluation_model";
    let (dir, store, settle) = crate::work_graph::tests::settle_fixture(task);
    let worker =
        json!({"runner_model":{"provider":"worker-provider","model":"worker-model"}}).to_string();
    store.with_conn(|conn| {
        conn.execute("INSERT INTO manager_task_evaluation(background_task_id,outcome,created_at,work_quality)
                      VALUES(?1,'rejected',1,25)", [task])?;
        conn.execute("UPDATE manager_task SET model_json=?2 WHERE background_task_id=?1", params![task, worker])?;
        Ok(())
    }).unwrap();
    store.settle_work_item(&settle).unwrap();
    let evaluation = store.get_evaluation(task).unwrap().unwrap();
    assert_eq!(evaluation.model_json.as_deref(), Some(worker.as_str()));
    assert_eq!(evaluation.outcome, "finalized");
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn work_score_report_iq_uses_launch_routing_and_excludes_unknown_only_in_narrow_ranges() {
    let (_dir, store, conn) = fixture();
    let seed = |task: &str, score: i64, live: Option<&str>, archived: Option<&str>| {
        conn.execute(
            "INSERT INTO manager_task(background_task_id,status_snapshot,time_created,time_updated,
                                      routing_json,routing_scan_json)
             VALUES(?1,'completed',1,1,?2,?3)",
            params![task, live, archived],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO manager_task_evaluation(background_task_id,created_at,outcome,work_quality,requirement_json)
             VALUES(?1,100,'finalized',?2,'{\"iq\":42}')",
            params![task, score],
        )
        .unwrap();
    };
    let other_project = r#"{"project_id":"other","requirements":{"iq":99}}"#;
    for iq in 0..=100 {
        let task = format!("exec-{iq}");
        let routing = json!({"project_id":"chosen","requirements":{"iq":iq}}).to_string();
        if iq % 2 == 0 {
            seed(&task, iq, Some(&routing), Some(other_project));
        } else {
            seed(&task, iq, None, Some(&routing));
        }
    }
    seed("other", 60, Some(other_project), None);
    seed("legacy", 60, Some(r#"{"project_id":"chosen"}"#), None);
    seed("malformed", 60, Some("{"), Some(other_project));

    let query = |project_id: Option<&str>, iq_min, iq_max| {
        store
            .work_score_report(&ScoreReportQuery {
                from_ms: 100,
                to_ms: 101,
                split_effort: false,
                project_id: project_id.map(str::to_owned),
                iq_min,
                iq_max,
            })
            .unwrap()
    };
    let chosen = Some("chosen");
    for (min, max) in [
        (None, None),
        (Some(0), Some(100)),
        (None, Some(100)),
        (Some(0), None),
    ] {
        let full = query(chosen, min, max);
        assert_eq!(full.scored_total, 102);
        assert_eq!(full.unknown_iq_count, 0);
    }

    let limited = query(chosen, Some(9), Some(10));
    assert_eq!(limited.scored_total, 2);
    assert_eq!(limited.rows.len(), 1);
    assert_eq!((limited.rows[0].min, limited.rows[0].max), (9, 10));
    assert_eq!(limited.rows[0].median, 9.5);
    assert_eq!(limited.unknown_worker_count, 2);
    assert_eq!(limited.unknown_iq_count, 1);

    let high = query(chosen, Some(90), None);
    assert_eq!(high.scored_total, 11);
    assert_eq!(high.unknown_iq_count, 1);
    let low = query(chosen, None, Some(0));
    assert_eq!(low.scored_total, 1);
    assert_eq!(low.rows[0].min, 0);

    let all_projects = query(None, None, Some(0));
    assert_eq!(all_projects.scored_total, 1);
    assert_eq!(all_projects.unknown_iq_count, 2);
    let plan = conn
        .prepare(&format!("EXPLAIN QUERY PLAN {IQ_REPORT_SQL}"))
        .unwrap()
        .query_map(params![100, 101], |row| row.get::<_, String>(3))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert!(
        plan.iter()
            .any(|step| step.contains("SEARCH e USING INDEX manager_task_evaluation_scored_time")),
        "{plan:?}"
    );
    assert_eq!(
        plan.iter()
            .filter(|step| step.contains("SEARCH t "))
            .count(),
        1,
        "{plan:?}"
    );
}

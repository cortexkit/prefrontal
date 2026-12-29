//! Operator detail reads and the bounded history of an agent's own status posts.

use rusqlite::{params, Connection, OptionalExtension};
use std::collections::BTreeMap;

use crate::{AlfonsoCoreStore, CoreStoreError};

#[cfg(test)]
#[path = "agent_details_history_tests.rs"]
mod history_tests;

pub struct ModuleSidekickCaller<'a> {
    pub module_id: &'a str,
    pub session: &'a str,
    pub placement: &'a prefrontal_core::manager::substrate::WorkerPlacement,
    pub project_id: Option<&'a str>,
}

const CLOSED_ASKS_SQL: &str = include_str!("agent_details_closed_asks.sql");
// SQLite needs the live index's partial predicate even when status is fixed to 'running'.
pub(crate) const LOSE_RUNNING_SIDEKICKS_SQL: &str =
    "UPDATE agent_sidekick_work INDEXED BY ownership_live_sidekicks
    SET status='lost',ended_at_ms=?1 WHERE status='running'
    AND status NOT IN ('answered','failed','lost','cancelled','timed_out')
    AND request_id NOT IN (SELECT value FROM json_each(?2))";
const HISTORY_PAGE_SQL: &str = concat!(
    include_str!("agent_details_history_candidates.sql"),
    include_str!("agent_details_owned_work.sql"),
    include_str!("agent_details_work_page.sql")
);
const ACTIVE_COUNTS_SQL: &str = concat!(
    include_str!("agent_details_owned_candidates.sql"),
    include_str!("agent_details_work_states.sql"),
    include_str!("agent_details_active_counts.sql")
);
const RUNNING_COUNTS_SQL: &str = concat!(
    include_str!("agent_details_owned_candidates.sql"),
    include_str!("agent_details_work_states.sql"),
    include_str!("agent_details_running_counts.sql")
);
const RUNNING_PAGE_SQL: &str = concat!(
    include_str!("agent_details_owned_candidates.sql"),
    include_str!("agent_details_owned_work.sql"),
    include_str!("agent_details_running_page.sql")
);
// Both paused reads start at the open-pause indexes, not the owner's history.
pub(crate) const PAUSED_COUNTS_SQL: &str = concat!(
    include_str!("agent_details_paused_candidates.sql"),
    include_str!("agent_details_work_states.sql"),
    include_str!("agent_details_paused_counts.sql")
);
pub(crate) const PAUSED_PAGE_SQL: &str = concat!(
    include_str!("agent_details_paused_candidates.sql"),
    include_str!("agent_details_owned_work.sql"),
    include_str!("agent_details_paused_page.sql")
);
pub(crate) const WAITING_COUNTS_SQL: &str = concat!(
    include_str!("routing_launch_wait_candidates.sql"),
    include_str!("agent_details_waiting_candidates.sql"),
    include_str!("agent_details_work_states.sql"),
    "SELECT agent_id,kind,count(*) FROM work WHERE status='pending' GROUP BY agent_id,kind"
);
pub(crate) const WAITING_PAGE_SQL: &str = concat!(
    include_str!("routing_launch_wait_candidates.sql"),
    include_str!("agent_details_waiting_candidates.sql"),
    include_str!("agent_details_owned_work.sql"),
    "SELECT * FROM work WHERE status='pending' ORDER BY sort_at DESC,kind DESC,id DESC LIMIT ?5"
);

/// Both the detail read and the fleet view use one ownership-aware aggregation,
/// so their running totals cannot drift apart.
pub(crate) fn running_counts_in(
    conn: &Connection,
    agents: &[&str],
) -> rusqlite::Result<BTreeMap<String, BTreeMap<String, i64>>> {
    live_counts_in(conn, RUNNING_COUNTS_SQL, agents)
}

pub(crate) fn waiting_counts_in(
    conn: &Connection,
    agents: &[&str],
) -> rusqlite::Result<BTreeMap<String, BTreeMap<String, i64>>> {
    live_counts_in(conn, WAITING_COUNTS_SQL, agents)
}

fn live_counts_in(
    conn: &Connection,
    sql: &str,
    agents: &[&str],
) -> rusqlite::Result<BTreeMap<String, BTreeMap<String, i64>>> {
    let mut counts = BTreeMap::<String, BTreeMap<String, i64>>::new();
    // The fleet view runs this on every pass that counts work; compiling the
    // statement costs several times more than running it.
    let mut stmt = conn.prepare_cached(sql)?;
    let rows = stmt.query_map(
        params![
            serde_json::to_string(agents).unwrap(),
            None::<i64>,
            None::<String>,
            None::<String>,
            None::<i64>,
            None::<String>,
            "running"
        ],
        |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, i64>(2)?,
            ))
        },
    )?;
    for row in rows {
        let (agent, kind, count) = row?;
        counts.entry(agent).or_default().insert(kind, count);
    }
    Ok(counts)
}

#[cfg(test)]
#[path = "agent_details_module_sidekick_tests.rs"]
mod module_sidekick_tests;

#[cfg(test)]
#[path = "agent_details_sidekick_perf_tests.rs"]
mod sidekick_perf_tests;

#[cfg(test)]
#[path = "agent_details_paused_tests.rs"]
mod paused_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_core::manager::ManagerTaskStore;
    use prefrontal_core::rooms::types::{BoardPostInput, BoardWriteLane, RoomIdentity};
    use serde_json::json;

    fn active_counts_fixture() -> (crate::ScratchDir, AlfonsoCoreStore) {
        let dir = crate::ScratchDir::new("agent-details-active-counts");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "details-active-counts",
            dir.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        crate::agent_details_fixtures::seed(&store).unwrap();
        (dir, store)
    }

    fn active_counts(store: &AlfonsoCoreStore) -> serde_json::Value {
        serde_json::to_value(store.agent_details_active_counts("agent_aaaaaaaa").unwrap()).unwrap()
    }

    #[test]
    fn sidekick_lane_receipts_submissions_and_first_answer_survive_reopen() {
        let (dir, store) = active_counts_fixture();
        store
            .record_agent_sidekick_work("sk_resume", "agent_aaaaaaaa", "resume", 1)
            .unwrap();
        for (session, position) in [("session-a", 1), ("session-retry", 1), ("sibling", 2)] {
            store
                .bind_agent_sidekick_task_session("sk_resume", position, session, "null")
                .unwrap();
        }
        let journal = json!({"turns":[{"send_id":"send-a","run_id":"run-a"}],"submitted":null,"submit_count":0}).to_string();
        store
            .save_sidekick_lane_journal("sk_resume", "session-a", &journal, false)
            .unwrap();
        store
            .save_sidekick_lane_submit("session-a", "{\"answer\":\"kept\"}")
            .unwrap();
        store
            .save_sidekick_lane_journal("sk_resume", "session-a", &journal, false)
            .unwrap();
        let saved: serde_json::Value =
            serde_json::from_str(&store.sidekick_lane_journals("sk_resume").unwrap()[0].1).unwrap();
        assert_eq!(saved["submitted"]["answer"], "kept");
        assert_eq!(saved["submit_count"], 1);
        store
            .save_sidekick_lane_journal("sk_resume", "session-a", &journal, true)
            .unwrap();
        let first = r#"{"answered":true,"text":"first answer"}"#;
        let failed = r#"{"answered":false,"text":"no answer"}"#;
        for (task, answer) in [(1, first), (1, failed), (2, failed)] {
            store
                .record_sidekick_lane_answer("sk_resume", task, answer)
                .unwrap();
        }
        drop(store);
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "details-active-counts",
            dir.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        assert_eq!(
            store
                .sidekick_lane_answer("sk_resume", 1)
                .unwrap()
                .as_deref(),
            Some(first)
        );
        assert_eq!(
            store
                .sidekick_lane_answer("sk_resume", 2)
                .unwrap()
                .as_deref(),
            Some(failed)
        );
        let (_, sessions) = store.sidekick_progress_sessions("sk_resume").unwrap();
        let outcomes: Vec<_> = sessions
            .iter()
            .map(|session| (session.identity.session_id.as_str(), session.answered))
            .collect();
        assert_eq!(
            outcomes,
            [
                ("session-a", Some(true)),
                ("session-retry", None),
                ("sibling", Some(false))
            ]
        );
        let saved: serde_json::Value =
            serde_json::from_str(&store.sidekick_lane_journals("sk_resume").unwrap()[0].1).unwrap();
        assert!(saved["submitted"].is_null());
        assert_eq!(saved["turns"][0]["send_id"], "send-a");
        assert_eq!(saved["turns"][0]["run_id"], "run-a");
    }

    #[test]
    fn agent_details_parents_batch_campaigns_verifiers_and_bound_callers() {
        let (_dir, store) = active_counts_fixture();
        crate::agent_details_fixtures::seed_tree(&store).unwrap();
        store.with_board_write_for_test(|c| {
            c.execute("UPDATE work_items SET campaign_id=NULL WHERE id='tree-slice-a'",[])?;
            c.execute("INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,task_id,bound_session,created_at,updated_at)
              VALUES('0123456789abcdef0123456789abcdef','worker',1,'broca','tree-worker','opaque-bound-caller',200,200)",[])?;
            c.execute("UPDATE worker_tool_call SET session_id='opaque-bound-caller' WHERE request_id='tree-ledger'",[])?;
            c.execute("INSERT INTO work_items(id,type,title,status,parent_id,created_by,created_at,updated_at,campaign_id,campaign_role)
              VALUES('opaque-verifier','task','Verify tree','open','tree-epic','head-tree',500,500,'ct_tree','s1v')",[])?;
            Ok(())
        }).unwrap();
        let rows = store.agent_details_work("agent_tree", None, 50).unwrap();
        let parents = store.agent_details_parents("agent_tree", &rows).unwrap();
        assert_eq!(parents.len(), rows.len());
        for (row, parent) in rows.iter().zip(parents) {
            let expected = match row.id.as_str() {
                "tree-slice-a" | "tree-slice-b" | "opaque-verifier" => Some("ct_tree"),
                "tree-ledger" | "tree-detached" => Some("tree-mason"),
                _ => None,
            };
            assert_eq!(
                parent.as_ref().map(|p| p.row.id.as_str()),
                expected,
                "{}",
                row.id
            );
            if expected == Some("ct_tree") {
                assert_eq!(
                    parent.unwrap().documents[0],
                    b"# Delegation tree\n\nShow stored parentage.\n"
                );
            }
        }
        assert!(store
            .agent_details_parents("agent_bbbbbbbb", &rows)
            .unwrap()
            .iter()
            .all(Option::is_none));
        assert!(store
            .agent_details_parents("agent_tree", &[])
            .unwrap()
            .is_empty());
    }

    #[test]
    fn agent_details_execution_run_ids_use_clocks_and_keep_undated_ids() {
        let state = json!({
            "mason_initial_run_id":"run-sid-initial",
            "active_run_id":"run-sid-active",
            "latest_run_id":"run-sid-latest",
            "mason_run_anchors":{"run-sid-z":100,"run-sid-a":200},
            "run_sends":{"run-sid-latest":{},"run-sid-z":{},"run-sid-a":{},"run-sid-unknown-z":{},"run-sid-unknown-a":{},"run-sid-initial":{}}
        });
        assert_eq!(
            execution_run_ids(Some(&state.to_string())),
            [
                "run-sid-initial",
                "run-sid-z",
                "run-sid-a",
                "run-sid-unknown-a",
                "run-sid-unknown-z",
                "run-sid-active",
                "run-sid-latest"
            ]
        );
        assert_eq!(
            execution_run_ids(Some(
                &json!({
                    "mason_initial_run_id":"run-sid-Example000000000000104",
                    "latest_run_id":"run-sid-Example000000000000104",
                    "run_sends":{"run-sid-Example000000000000104":{}}
                })
                .to_string()
            )),
            ["run-sid-Example000000000000104"]
        );
        assert!(execution_run_ids(Some("not json")).is_empty());
    }

    #[test]
    fn agent_details_executions_batch_retries_attempts_and_runner_substrates() {
        let (_dir, store) = active_counts_fixture();
        crate::agent_details_fixtures::seed_executions(&store).unwrap();
        store.with_board_write_for_test(|c| {
            for runner in ["thalamus-harness", "pi"] {
                c.execute("INSERT INTO manager_task(background_task_id,parent_session_id,session_id,description,substrate,task_state,status_snapshot,time_created,time_updated)
                  VALUES(?1,'head-a',?1,?1,?2,'running','running',100,100)", params![format!("bg_{runner}"),runner])?;
            }
            Ok(())
        }).unwrap();
        let rows = store
            .agent_details_work("agent_aaaaaaaa", None, 50)
            .unwrap();
        let executions = store.agent_details_executions(&rows).unwrap();
        assert_eq!(executions.len(), rows.len());
        let get = |id: &str| &executions[rows.iter().position(|row| row.id == id).unwrap()];
        assert_eq!(
            get("wi_bg_broca")
                .iter()
                .map(|e| e.raw_session.as_str())
                .collect::<Vec<_>>(),
            ["bg_broca_first", "session-bg_broca"]
        );
        assert_eq!(
            get("wi_bg_broca")[1].run_ids,
            [
                "run-sid-current-1",
                "run-sid-current-2",
                "run-sid-current-3"
            ]
        );
        assert_eq!(get("ct_athena").len(), 3);
        assert_eq!(get("sk_research")[0].raw_session, "sidekick-lead");
        assert!(get("sk_research")[0].run_ids.is_empty());
        assert!(get("ct_spec").is_empty());
        assert_eq!(get("wi_bg_native")[0].runner, "opencode");
        assert_eq!(get("bg_thalamus-harness")[0].runner, "thalamus-harness");
        assert_eq!(get("bg_pi")[0].runner, "pi");
        assert!(store.agent_details_executions(&[]).unwrap().is_empty());
    }

    #[test]
    fn agent_details_sidekick_lane_executions_survive_restart_in_task_attempt_order() {
        let (dir, store) = active_counts_fixture();
        crate::agent_details_fixtures::seed_sidekick_lanes(&store).unwrap();
        store
            .bind_agent_sidekick_task_session(
                "sk_lane_executions",
                1,
                "sidekick-map-z-first",
                "\"fixture/reader\"",
            )
            .unwrap();
        drop(store);
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "details-active-counts",
            dir.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        let rows = store
            .agent_details_work("agent_eeeeeeee", None, 50)
            .unwrap();
        assert_eq!(rows.len(), 2);
        let executions = store.agent_details_executions(&rows).unwrap();
        let index = rows
            .iter()
            .position(|row| row.id == "sk_lane_executions")
            .unwrap();
        assert_eq!(
            executions[index],
            [
                ("sidekick-map-z-first", 1),
                ("sidekick-map-a-retry", 1),
                ("sidekick-explore-first", 2)
            ]
            .map(|(session, position)| Execution {
                runner: "broca".into(),
                harness: "broca".into(),
                raw_session: session.into(),
                execution_id: None,
                run_ids: Vec::new(),
                task_position: Some(position),
                route: None,
                released: false,
            })
        );
        let sessions = store.agent_sidekick_sessions("sk_lane_executions").unwrap();
        assert_eq!(sessions.len(), 3);
        store
            .bind_agent_sidekick_work(
                "sk_lane_executions",
                "sidekick-explore-first",
                "\"fixture/reader\"",
            )
            .unwrap();
        assert_eq!(store.agent_details_executions(&rows).unwrap(), executions);
        let old_rows = store
            .agent_details_work("agent_aaaaaaaa", None, 50)
            .unwrap();
        let old = store.agent_details_executions(&old_rows).unwrap();
        let index = old_rows
            .iter()
            .position(|row| row.id == "sk_research")
            .unwrap();
        assert_eq!(
            old[index],
            [Execution {
                runner: "broca".into(),
                harness: "broca".into(),
                raw_session: "sidekick-lead".into(),
                execution_id: None,
                run_ids: Vec::new(),
                task_position: None,
                route: None,
                released: false,
            }]
        );
    }

    /// Five masons run while twenty newer, already finished sidekick requests sit
    /// ahead of them in the work list: the shape of an agent that starts many

    /// short sidekicks between its long-running workers. The masons record no
    /// work evaluation, so nothing here depends on a recorded quality score. The masons have no
    /// evaluation rows, so nothing here depends on recorded work quality.
    fn busy_fixture() -> (crate::ScratchDir, AlfonsoCoreStore) {
        let dir = crate::ScratchDir::new("agent-details-running-work");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "details-running-work",
            dir.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        store
            .with_board_write_for_test(|c| {
                c.execute("INSERT INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES('details-local','local','local')", [])?;
                let machine: String = c.query_row("SELECT machine_id FROM machine_binding WHERE binding_kind='local' LIMIT 1", [], |r| r.get(0))?;
                c.execute("INSERT INTO agent(agent_id, name, tag, role, residence_machine_id, residence_harness, residence_address_json, residence_epoch, residence_state, created_at_ms, updated_at_ms)
                  VALUES('agent_dddddddd','agent_dddddddd','fixture','assistant',?1,'opencode',?2,0,'live',100,100)",
                  params![machine, r#"{"server":"server","session":"head-d","version":1}"#])?;
                for i in 0..5 {
                    let task = format!("bg_d_running_{i}");
                    c.execute("INSERT INTO manager_task(background_task_id,parent_session_id,session_id,description,substrate,task_state,status_snapshot,time_created,time_updated,started_at)
                      VALUES(?1,'head-d',?2,?1,'opencode','running','running',?3,?3,?3)",
                      params![task, format!("session-{task}"), 300 + i])?;
                    c.execute("INSERT INTO work_items(id,type,title,description,status,created_by,created_at,updated_at) VALUES(?1,'task',?2,?2,'in_progress','head-d',?3,?3)",
                      params![format!("wi_{task}"), format!("Port module {i}"), 300 + i])?;
                    c.execute("INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at,origin_directory) VALUES(?1,?2,?3,?4,'/fixture')",
                      params![format!("x_{task}"), format!("wi_{task}"), task, 300 + i])?;
                }
                Ok(())
            })
            .unwrap();
        for i in 0..20 {
            let id = format!("sk_short_{i:02}");
            store
                .record_agent_sidekick_work(&id, "agent_dddddddd", "Review a comment", 1_000 + i)
                .unwrap();
            store
                .finish_agent_sidekick_work(&id, "answered", 2_000 + i)
                .unwrap();
        }
        (dir, store)
    }

    #[test]
    fn agent_details_running_work_lists_rows_the_first_page_hides() {
        let (_dir, store) = busy_fixture();
        let page = store
            .agent_details_work("agent_dddddddd", None, 20)
            .unwrap();
        assert!(page
            .iter()
            .all(|row| row.kind == "sidekick" && row.status == "answered"));
        let running = store
            .agent_details_running_work("agent_dddddddd", None, 51)
            .unwrap();
        let ids: Vec<&str> = running.iter().map(|row| row.id.as_str()).collect();
        assert_eq!(
            ids,
            [
                "wi_bg_d_running_4",
                "wi_bg_d_running_3",
                "wi_bg_d_running_2",
                "wi_bg_d_running_1",
                "wi_bg_d_running_0"
            ]
        );
        assert_eq!(
            store
                .agent_details_running_counts("agent_dddddddd")
                .unwrap(),
            BTreeMap::from([("mason".into(), 5)])
        );
        let masons = vec!["mason".to_string()];
        assert_eq!(
            store
                .agent_details_running_work("agent_dddddddd", Some(&masons), 51)
                .unwrap()
                .len(),
            5
        );
        assert!(store
            .agent_details_running_work("agent_dddddddd", Some(&["consult".to_string()]), 51)
            .unwrap()
            .is_empty());
        // The list stops at the requested size; this fixture has more matching rows.
        assert_eq!(
            store
                .agent_details_running_work("agent_dddddddd", None, 2)
                .unwrap()
                .len(),
            2
        );
    }

    fn running_counts(store: &AlfonsoCoreStore) -> serde_json::Value {
        serde_json::to_value(
            store
                .agent_details_running_counts("agent_aaaaaaaa")
                .unwrap(),
        )
        .unwrap()
    }

    fn exec(store: &AlfonsoCoreStore, sql: &str) {
        store
            .with_board_write_for_test(|c| c.execute_batch(sql))
            .unwrap();
    }

    #[test]
    fn agent_details_paused_counts_and_lists_include_only_owned_open_pauses() {
        let (_dir, store) = active_counts_fixture();
        exec(&store, "UPDATE manager_task SET task_state='completed',status_snapshot='completed' WHERE background_task_id='bg_broca'");
        let active = active_counts(&store);
        assert!(store
            .record_task_pause("bg_broca", "head-a", "Review delivery", None, 700)
            .unwrap());
        assert_eq!(active_counts(&store), active);
        assert_eq!(
            store.agent_details_paused_counts("agent_aaaaaaaa").unwrap(),
            BTreeMap::from([("mason".into(), 1)])
        );
        let rows = store
            .agent_details_paused_work("agent_aaaaaaaa", None, 50)
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].status, "paused");
        assert_eq!(rows[0].paused_at_ms, Some(700));
        assert_eq!(rows[0].paused_reason.as_deref(), Some("Review delivery"));
        assert!(store
            .agent_details_paused_work("agent_bbbbbbbb", None, 50)
            .unwrap()
            .is_empty());
        assert!(store
            .agent_details_paused_work("agent_aaaaaaaa", Some(&["sidekick".into()]), 50)
            .unwrap()
            .is_empty());
        for i in 0..51 {
            let id = format!("bg_paused_{i:02}");
            store.with_board_write_for_test(|c| c.execute(
                "INSERT INTO manager_task(background_task_id,parent_session_id,description,substrate,task_state,status_snapshot,time_created,time_updated,started_at) VALUES(?1,'head-a',?1,'opencode','running','running',?2,?2,?2)",
                params![id, 1_000 + i],
            )).unwrap();
            assert!(store
                .record_task_pause(&id, "head-a", "Hold", None, 2_000)
                .unwrap());
        }
        let counts = store.agent_details_paused_counts("agent_aaaaaaaa").unwrap();
        assert_eq!(
            counts,
            BTreeMap::from([("mason".into(), 1), ("sidekick".into(), 51)])
        );
        let rows = store
            .agent_details_paused_work("agent_aaaaaaaa", None, 50)
            .unwrap();
        assert_eq!(rows.len(), 50);
        assert_eq!(rows[0].id, "bg_paused_50");
        assert!(store
            .agent_details_running_counts("agent_aaaaaaaa")
            .unwrap()
            .get("sidekick")
            .is_none());
        assert!(store
            .agent_details_running_work("agent_aaaaaaaa", None, 50)
            .unwrap()
            .iter()
            .all(|row| row.paused_at_ms.is_none()));
        store.complete_task_resume("bg_paused_50", 2_100).unwrap();
        assert_eq!(
            store.agent_details_paused_counts("agent_aaaaaaaa").unwrap()["sidekick"],
            50
        );
        assert_eq!(
            store
                .agent_details_running_counts("agent_aaaaaaaa")
                .unwrap()["sidekick"],
            1
        );
        for task in ["bg_broca", "bg_paused_49"] {
            store.mark_finalized(task, 2_200).unwrap();
            store
                .with_board_write_for_test(|c| {
                    c.execute(
                        "UPDATE manager_task_pause SET resumed_at=NULL WHERE background_task_id=?1",
                        [task],
                    )
                })
                .unwrap();
        }
        assert_eq!(
            store.agent_details_paused_counts("agent_aaaaaaaa").unwrap(),
            BTreeMap::from([("sidekick".into(), 49)])
        );
        assert!(store
            .agent_details_paused_work("agent_aaaaaaaa", None, 100)
            .unwrap()
            .iter()
            .all(|row| row.id != "bg_broca" && row.id != "bg_paused_49"));
        assert_eq!(
            store
                .agent_details_running_counts("agent_aaaaaaaa")
                .unwrap()["sidekick"],
            1
        );
        let history = store
            .agent_details_work("agent_aaaaaaaa", None, 100)
            .unwrap();
        assert!(history
            .iter()
            .filter(|row| row.task_id.as_deref() == Some("bg_broca")
                || row.task_id.as_deref() == Some("bg_paused_49"))
            .all(|row| row.status != "paused" && row.paused_at_ms.is_none()));
    }

    #[test]
    fn agent_details_running_counts_mason_need_a_started_latest_task() {
        let (_dir, store) = active_counts_fixture();
        assert_eq!(
            running_counts(&store),
            json!({"mason":2,"consult":1,"spec_campaign":1})
        );
        // bg_broca is idle, blocked on an open ask: it keeps its slot and still runs.
        // bg_native is a relaunch queued for a model slot. The campaign slice and its
        // verify leaf were minted but never launched, so they have no execution.
        exec(
            &store,
            "INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,question,options_json,asked_at)
               VALUES('ask_open','parent_session','session-bg_broca','Which file?','[]',450);
             UPDATE manager_task SET task_state='pending',status_snapshot='pending',started_at=NULL
               WHERE background_task_id='bg_native';
             INSERT INTO work_items(id,type,title,status,created_by,created_at,updated_at,campaign_id,campaign_role)
               VALUES('wi_slice','task','Slice one','open','head-a',500,500,'ct_spec','s1'),
                     ('wi_verify','task','Verify slice one','open','head-a',500,500,'ct_spec','s1v');",
        );
        assert_eq!(
            active_counts(&store),
            json!({"mason":4,"consult":1,"spec_campaign":1})
        );
        assert_eq!(
            running_counts(&store),
            json!({"mason":1,"consult":1,"spec_campaign":1})
        );
        let set_native = |state: &str| {
            store
                .with_board_write_for_test(|c| {
                    c.execute(
                        "UPDATE manager_task SET task_state=?1 WHERE background_task_id='bg_native'",
                        [state],
                    )
                })
                .unwrap();
        };
        for state in ["starting", "running", "completing"] {
            set_native(state);
            assert_eq!(running_counts(&store)["mason"], 2, "{state}");
        }
        for state in [
            "pending",
            "detached_pending",
            "detached_running",
            "completed",
            "error",
            "cancelled",
            "interrupt",
        ] {
            set_native(state);
            assert_eq!(running_counts(&store)["mason"], 1, "{state}");
        }
        // Older tasks have only the public status snapshot.
        for (snapshot, running) in [("running", 2), ("pending", 1), ("completed", 1)] {
            store
                .with_board_write_for_test(|c| {
                    c.execute(
                        "UPDATE manager_task SET task_state=NULL,status_snapshot=?1
                         WHERE background_task_id='bg_native'",
                        [snapshot],
                    )
                })
                .unwrap();
            assert_eq!(running_counts(&store)["mason"], running, "{snapshot}");
        }
        // Every row the list returns is one the counts include, per kind.
        let kind_totals = |rows: Vec<WorkRow>| {
            let mut totals = BTreeMap::new();
            for row in rows {
                *totals.entry(row.kind).or_insert(0) += 1;
            }
            totals
        };
        assert_eq!(
            kind_totals(
                store
                    .agent_details_running_work("agent_aaaaaaaa", None, 50)
                    .unwrap()
            ),
            store
                .agent_details_running_counts("agent_aaaaaaaa")
                .unwrap()
        );
        // A closed work item stops counting even if its task row was never closed.
        exec(
            &store,
            "UPDATE manager_task SET task_state='running' WHERE background_task_id='bg_native';
             UPDATE work_items SET status='done' WHERE id='wi_bg_broca'",
        );
        assert_eq!(running_counts(&store)["mason"], 1);
        // A background task without a work item follows the same task states.
        exec(
            &store,
            "INSERT INTO manager_task(background_task_id,parent_session_id,description,substrate,task_state,status_snapshot,time_created,time_updated)
             VALUES('bg_lone','head-a','Lone task','opencode','pending','pending',600,600);",
        );
        assert_eq!(active_counts(&store)["sidekick"], 1);
        assert!(running_counts(&store).get("sidekick").is_none());
        exec(
            &store,
            "UPDATE manager_task SET task_state='running',status_snapshot='running',started_at=610
             WHERE background_task_id='bg_lone'",
        );
        assert_eq!(running_counts(&store)["sidekick"], 1);
    }

    #[test]

    fn agent_details_running_counts_sidekick_requests_while_running() {
        let (_dir, store) = active_counts_fixture();
        store
            .record_agent_sidekick_work("sk_legacy", "agent_aaaaaaaa", "Legacy research", 400)
            .unwrap();
        store
            .record_agent_sidekick_request(
                "sk_detached",
                "agent_aaaaaaaa",
                "Research",
                None,
                "Read",
                400,
            )
            .unwrap();
        exec(
            &store,
            "INSERT INTO awaited_work(module_id,work_key,owner_kind,owner_id,label,state,instance,opened_at_ms)
             VALUES('prefrontal','sk_detached','head','head-a','Research','open','prefrontal',400);",
        );
        assert_eq!(running_counts(&store)["sidekick"], 2);
        // The detached request's own state wins over the work row's.
        exec(
            &store,
            "UPDATE awaited_work SET state='done',ended_at_ms=500,summary='Done'
             WHERE module_id='prefrontal' AND work_key='sk_detached'",
        );
        assert_eq!(running_counts(&store)["sidekick"], 1);
        for state in ["answered", "failed", "lost", "cancelled", "timed_out"] {
            store
                .finish_agent_sidekick_work("sk_legacy", state, 500)
                .unwrap();
            assert!(running_counts(&store).get("sidekick").is_none(), "{state}");
        }
    }

    #[test]
    fn agent_details_running_counts_consults_leave_out_owner_waits() {
        let (_dir, store) = active_counts_fixture();
        let phase = |id: &str, phase: &str| {
            store
                .with_board_write_for_test(|c| {
                    c.execute(
                        "UPDATE consult SET phase=?2 WHERE consult_id=?1",
                        [id, phase],
                    )
                })
                .unwrap();
        };
        for (id, running, waiting) in [
            (
                "ct_athena",
                &["classify", "gather", "fanout", "merge", "synthesize"][..],
                &[][..],
            ),
            (
                "ct_spec",
                &[
                    "classify",
                    "gather",
                    "spec_rounds_pending",
                    "fanout",
                    "merge",
                    "synthesize",
                    "mint",
                    "dispatch",
                    "close",
                ][..],
                &["clarify", "mint_pending"][..],
            ),
        ] {
            let kind = if id == "ct_spec" {
                "spec_campaign"
            } else {
                "consult"
            };
            let base = running_counts(&store)[kind].as_i64().unwrap();
            for p in running {
                phase(id, p);
                assert_eq!(running_counts(&store)[kind], base, "{id} {p}");
            }
            for p in waiting.iter().chain(&["done", "failed"]) {
                phase(id, p);
                assert_eq!(
                    running_counts(&store)[kind].as_i64().unwrap_or(0),
                    base - 1,
                    "{id} {p}"
                );
            }
            if id == "ct_spec" {
                phase(id, "clarify");
                assert_eq!(active_counts(&store)["spec_campaign"], 1);
            }
        }
    }

    #[test]
    fn agent_details_active_counts_include_old_work_behind_finished_pages() {
        let (_dir, store) = active_counts_fixture();
        store
            .record_agent_sidekick_work("sk_running", "agent_aaaaaaaa", "Still reading", 350)
            .unwrap();
        for i in 0..25 {
            let id = format!("sk_finished_{i}");
            store
                .record_agent_sidekick_work(&id, "agent_aaaaaaaa", "Newer research", 1_000 + i)
                .unwrap();
            store
                .finish_agent_sidekick_work(&id, "answered", 2_000 + i)
                .unwrap();
        }
        let page = store
            .agent_details_work("agent_aaaaaaaa", None, 20)
            .unwrap();
        assert_eq!(page.len(), 20);
        assert!(page
            .iter()
            .all(|row| row.kind == "sidekick" && row.status == "answered"));
        assert_eq!(
            active_counts(&store),
            json!({"mason":2,"sidekick":1,"consult":1,"spec_campaign":1})
        );
        assert_eq!(
            store.agent_details_active_counts("agent_bbbbbbbb").unwrap(),
            BTreeMap::from([("mason".into(), 1)])
        );
        assert!(store
            .agent_details_active_counts("unknown-agent")
            .unwrap()
            .is_empty());
    }

    /// The phone's Work tab lists `running`. A V1 spec that nothing can move
    /// without its owner used to report its engine phase there forever; it now
    /// reports awaiting_owner and leaves the running list and counts.
    #[test]
    fn a_v1_spec_waiting_on_its_owner_is_not_running() {
        let (_dir, store) = active_counts_fixture();
        let running = |store: &AlfonsoCoreStore| {
            store
                .agent_details_running_work("agent_aaaaaaaa", None, 51)
                .unwrap()
                .into_iter()
                .filter(|row| row.id == "ct_spec")
                .map(|row| row.status)
                .collect::<Vec<_>>()
        };
        store
            .with_board_write_for_test(|c| {
                c.execute_batch(
                    "UPDATE consult SET phase='dispatch' WHERE consult_id='ct_spec';
                     INSERT INTO campaign(campaign_id,phase,round_cursor,created_at,updated_at)
                       VALUES('ct_spec','dispatch',-1,100,100);
                     INSERT INTO work_graph_mint(campaign_id,revision,epic_id,payload_hash,payload_json,rigor,verifier_inventory,created_at)
                       VALUES('ct_spec',0,'wi:ct_spec:0:e','hash','{}','R1',0,100);
                     INSERT INTO work_items(id,type,title,status,created_by,created_at,updated_at,campaign_id,campaign_revision,campaign_role)
                       VALUES('wi:ct_spec:0:e','epic','Spec','open','head-a',100,100,'ct_spec',0,'e');
                     INSERT INTO work_items(id,type,title,status,created_by,created_at,updated_at,campaign_id,campaign_revision,campaign_role,parent_id)
                       VALUES('wi:ct_spec:0:s1','task','Slice','open','head-a',100,100,'ct_spec',0,'s1','wi:ct_spec:0:e');",
                )

            })
            .unwrap();
        assert_eq!(running(&store), vec!["dispatch".to_string()]);
        assert_eq!(
            store
                .agent_details_running_counts("agent_aaaaaaaa")
                .unwrap()
                .get("spec_campaign"),
            Some(&1)
        );

        store
            .with_board_write_for_test(|c| {
                c.execute(
                    "UPDATE work_items SET status='cancelled' WHERE id='wi:ct_spec:0:s1'",
                    [],
                )
            })
            .unwrap();
        assert!(running(&store).is_empty());
        assert_eq!(
            store
                .agent_details_running_counts("agent_aaaaaaaa")
                .unwrap()
                .get("spec_campaign"),
            None
        );
        let row = store
            .agent_details_work("agent_aaaaaaaa", None, 50)
            .unwrap()
            .into_iter()
            .find(|row| row.id == "ct_spec")
            .unwrap();
        assert_eq!(row.status, "awaiting_owner");
        assert_eq!(
            active_counts(&store)["spec_campaign"],
            1,
            "still active, only not running"
        );
    }

    #[test]
    fn agent_details_active_counts_drop_finished_rows_without_changing_work_counts() {
        let (_dir, store) = active_counts_fixture();
        store
            .record_agent_sidekick_work("sk_running", "agent_aaaaaaaa", "Reading", 400)
            .unwrap();
        let all_time = store.agent_details_work_counts("agent_aaaaaaaa").unwrap();
        assert_eq!(
            active_counts(&store),
            json!({"mason":2,"sidekick":1,"consult":1,"spec_campaign":1})
        );
        store
            .finish_agent_sidekick_work("sk_running", "answered", 500)
            .unwrap();
        assert_eq!(
            active_counts(&store),
            json!({"mason":2,"consult":1,"spec_campaign":1})
        );
        store.with_board_write_for_test(|c| c.execute_batch(
            "UPDATE manager_task SET task_state='completed',completed_at=600 WHERE parent_session_id='head-a';
             UPDATE consult SET phase='done',updated_at=600 WHERE caller_session='head-a';"
        )).unwrap();
        assert_eq!(active_counts(&store), json!({}));
        assert_eq!(
            store.agent_details_work_counts("agent_aaaaaaaa").unwrap(),
            all_time
        );
    }

    #[test]
    fn agent_details_active_counts_use_each_source_terminal_states() {
        let (_dir, store) = active_counts_fixture();
        store.with_board_write_for_test(|c| c.execute_batch(
            "INSERT INTO manager_task(background_task_id,parent_session_id,description,substrate,task_state,status_snapshot,time_created,time_updated)
             VALUES('bg_sidekick','head-a','Task research','opencode','running','running',400,400);
              INSERT INTO awaited_work(module_id,work_key,owner_kind,owner_id,label,state,instance,opened_at_ms)
              VALUES('prefrontal','sk_detached','head','head-a','Research','open','prefrontal',400);"
        )).unwrap();
        store
            .record_agent_sidekick_work("sk_legacy", "agent_aaaaaaaa", "Legacy research", 400)
            .unwrap();
        store
            .record_agent_sidekick_request(
                "sk_detached",
                "agent_aaaaaaaa",
                "Research",
                None,
                "Read the sources",
                400,
            )
            .unwrap();

        for state in [
            "pending",
            "starting",
            "running",
            "completing",
            "detached_pending",
            "detached_running",
        ] {
            store
                .with_board_write_for_test(|c| {
                    c.execute(
                        "UPDATE manager_task SET task_state=?1 WHERE parent_session_id='head-a'",
                        [state],
                    )
                })
                .unwrap();
            assert_eq!(
                active_counts(&store),
                json!({"mason":2,"sidekick":3,"consult":1,"spec_campaign":1}),
                "{state}"
            );
        }
        for state in ["completed", "error", "cancelled", "interrupt"] {
            store
                .with_board_write_for_test(|c| {
                    c.execute(
                        "UPDATE manager_task SET task_state=?1 WHERE parent_session_id='head-a'",
                        [state],
                    )
                })
                .unwrap();
            assert_eq!(
                active_counts(&store),
                json!({"sidekick":2,"consult":1,"spec_campaign":1}),
                "{state}"
            );
        }
        // Legacy tasks can have only a public status snapshot, with no canonical state.
        store.with_board_write_for_test(|c| c.execute_batch("UPDATE manager_task SET task_state=NULL,status_snapshot='completed' WHERE parent_session_id='head-a'")).unwrap();
        assert_eq!(
            active_counts(&store),
            json!({"sidekick":2,"consult":1,"spec_campaign":1})
        );
        store
            .with_board_write_for_test(|c| {
                c.execute_batch(
                    "UPDATE manager_task SET task_state='running' WHERE parent_session_id='head-a'",
                )
            })
            .unwrap();
        for state in ["done", "cancelled", "settled"] {
            store
                .with_board_write_for_test(|c| {
                    c.execute(
                        "UPDATE work_items SET status=?1 WHERE created_by='head-a'",
                        [state],
                    )
                })
                .unwrap();
            assert_eq!(
                active_counts(&store),
                json!({"sidekick":3,"consult":1,"spec_campaign":1}),
                "{state}"
            );
        }
        for state in ["answered", "failed", "lost", "cancelled", "timed_out"] {
            store.with_board_write_for_test(|c| {

                c.execute("UPDATE agent_sidekick_work SET status=?1,ended_at_ms=500 WHERE request_id='sk_legacy'", [state])?;
                c.execute("UPDATE awaited_work SET state=CASE ?1 WHEN 'answered' THEN 'done' WHEN 'timed_out' THEN 'failed' ELSE ?1 END,ended_at_ms=500,summary='Finished' WHERE module_id='prefrontal' AND work_key='sk_detached'", [state])
            }).unwrap();
            assert_eq!(
                active_counts(&store),
                json!({"sidekick":1,"consult":1,"spec_campaign":1}),
                "{state}"
            );
        }
        for state in ["done", "failed"] {
            store
                .with_board_write_for_test(|c| {
                    c.execute(
                        "UPDATE consult SET phase=?1 WHERE caller_session='head-a'",
                        [state],
                    )
                })
                .unwrap();
            assert_eq!(active_counts(&store), json!({"sidekick":1}), "{state}");
        }
        store
            .with_board_write_for_test(|c| {
                c.execute(
                    "UPDATE consult SET phase='superseded' WHERE consult_id='ct_spec'",
                    [],
                )
            })
            .unwrap();
        assert_eq!(active_counts(&store), json!({"sidekick":1}));
    }

    #[test]
    fn agent_details_active_and_running_counts_use_ownership_indexes() {
        assert_counts_use_ownership_indexes(ACTIVE_COUNTS_SQL);
        assert_counts_use_ownership_indexes(RUNNING_COUNTS_SQL);
    }

    #[test]
    fn agent_details_waiting_queries_start_from_the_pending_launch_index() {
        let (_dir, store) = active_counts_fixture();
        for sql in [WAITING_PAGE_SQL, WAITING_COUNTS_SQL] {
            let plan: Vec<String> = store
                .with_read(|conn| {
                    use rusqlite::types::Null;
                    conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                        .query_map(
                            params![
                                r#"["agent_aaaaaaaa"]"#,
                                Null,
                                Null,
                                Null,
                                50,
                                Null,
                                "waiting"
                            ],
                            |row| row.get(3),
                        )?
                        .collect()
                })
                .unwrap();
            let details = plan.join("\n");
            println!("SQLite {} waiting work:\n{details}", rusqlite::version());
            for index in [
                "manager_task_queued_launch_idx",
                "manager_task_pause_active_idx",
                "work_item_executions_background_task_id_idx",
            ] {
                assert!(details.contains(index), "missing {index}:\n{details}");
            }
        }
    }

    fn assert_counts_use_ownership_indexes(sql: &str) {
        let (_dir, store) = active_counts_fixture();
        let plan: Vec<String> = store
            .with_read(|c| {
                c.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                    .query_map(
                        params![
                            serde_json::to_string(&["agent_aaaaaaaa"]).unwrap(),
                            None::<i64>,
                            None::<String>,
                            None::<String>,
                            None::<i64>,
                            None::<String>,
                            "running"
                        ],
                        |row| row.get(3),
                    )?
                    .collect()
            })
            .unwrap();
        let details = plan.join("\n");
        println!("SQLite {} agent counts:\n{details}", rusqlite::version());
        assert!(
            plan.iter()
                .any(|line| line.contains("USING PRIMARY KEY (kind=? AND id=?)")),
            "missing ownership primary-key lookup:\n{details}"
        );
        for index in [
            "ownership_live_tasks",
            "ownership_live_items",
            "ownership_live_consults",
            "ownership_live_sidekicks",
            "SEARCH w USING COVERING INDEX awaited_work_module_open (module_id=?)",
            "SEARCH w USING INDEX sqlite_autoindex_awaited_work_1 (module_id=? AND work_key=?)",
            "work_item_executions_background_task_id_idx",
            "board_version_latest_execution_idx",
        ] {
            assert!(
                plan.iter().any(|line| line.contains(index)),
                "missing indexed search {index}:\n{details}"
            );
        }
        // Live partial indexes exclude history; unrestricted base-table scans do not.
        for table in [
            "wi",
            "nx",
            "x",
            "c",
            "legacy",
            "w",
            "awaited_work",
            "agent",
            "session_scope",
            "manager_task",
            "work_items",
            "work_item_executions",
            "agent_sidekick_work",
            "consult",
        ] {
            assert!(
                !plan.iter().any(|line| (line == &format!("SCAN {table}")
                    || line.starts_with(&format!("SCAN {table} ")))
                    && !line.contains("ownership_live_")),
                "full-table scan {table}:\n{details}"
            );
        }
    }

    #[test]
    fn sidekick_detail_lists_every_task_session_with_its_stored_position() {
        let dir = crate::ScratchDir::new("sidekick-task-sessions");
        let descriptor =
            crate::dev_descriptor("details-tasks", dir.join("store.db").to_string_lossy());
        let store = crate::open_migrated_for_tests(&descriptor).unwrap();
        store
            .record_agent_sidekick_request(
                "request",
                "agent",
                "map: entry points",
                None,
                r#"[{"map":"entry points"},{"explore":"ownership"},{"review":"staged"}]"#,
                1,
            )
            .unwrap();
        store
            .record_agent_sidekick_work("other", "agent", "other", 2)
            .unwrap();
        for (position, session, model) in [
            (3, "review-b", "\"review-model-b\""),
            (1, "map-retry", "\"map-model-retry\""),
            (2, "explore", "\"explore-model\""),
            (3, "review-a", "\"review-model-a\""),
            (1, "map-a", "\"map-model\""),
        ] {
            store
                .bind_agent_sidekick_task_session("request", position, session, model)
                .unwrap();
        }
        store
            .bind_agent_sidekick_task_session("other", 1, "other-session", "null")
            .unwrap();
        drop(store);
        let store = crate::open_migrated_for_tests(&descriptor).unwrap();
        let rows = store.agent_sidekick_sessions("request").unwrap();
        assert_eq!(
            rows,
            vec![
                SidekickSessionRow {
                    session_id: "map-a".into(),
                    task_position: Some(1),
                    model_json: Some("\"map-model\"".into())
                },
                SidekickSessionRow {
                    session_id: "map-retry".into(),
                    task_position: Some(1),
                    model_json: Some("\"map-model-retry\"".into())
                },
                SidekickSessionRow {
                    session_id: "explore".into(),
                    task_position: Some(2),
                    model_json: Some("\"explore-model\"".into())
                },
                SidekickSessionRow {
                    session_id: "review-a".into(),
                    task_position: Some(3),
                    model_json: Some("\"review-model-a\"".into())
                },
                SidekickSessionRow {
                    session_id: "review-b".into(),
                    task_position: Some(3),
                    model_json: Some("\"review-model-b\"".into())
                },
            ]
        );
        assert!(store.agent_sidekick_sessions("missing").unwrap().is_empty());
    }

    #[test]
    fn sidekick_task_bindings_are_idempotent_and_keep_the_original_position() {
        let dir = crate::ScratchDir::new("sidekick-task-binding");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "details-binding",
            dir.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        store
            .record_agent_sidekick_work("request", "agent", "title", 1)
            .unwrap();
        assert!(store
            .bind_agent_sidekick_task_session("missing", 1, "session", "null")
            .is_err());
        assert!(store
            .bind_agent_sidekick_task_session("request", 0, "session", "null")
            .is_err());
        store
            .bind_agent_sidekick_task_session("request", 2, "session", "null")
            .unwrap();
        store
            .with_conn(|conn| {
                conn.execute_batch(
                    "CREATE TABLE binding_updates (model_json TEXT);
                 CREATE TRIGGER count_binding_update AFTER UPDATE ON agent_sidekick_task_session
                 BEGIN INSERT INTO binding_updates VALUES (NEW.model_json); END;",
                )
            })
            .unwrap();
        let writes = || {
            store
                .with_read(|conn| {
                    conn.query_row("SELECT count(*) FROM binding_updates", [], |row| {
                        row.get::<_, i64>(0)
                    })
                })
                .unwrap()
        };
        store
            .bind_agent_sidekick_task_session("request", 2, "session", "null")
            .unwrap();
        assert_eq!(writes(), 0, "an identical binding must not update the row");
        assert!(store
            .bind_agent_sidekick_task_session("request", 3, "session", "null")
            .is_err());
        store
            .bind_agent_sidekick_task_session("request", 2, "session", "\"model\"")
            .unwrap();
        assert_eq!(writes(), 1);
        assert!(store
            .bind_agent_sidekick_task_session("request", 3, "session", "null")
            .is_err());
        assert_eq!(
            store.agent_sidekick_sessions("request").unwrap(),
            vec![SidekickSessionRow {
                session_id: "session".into(),
                task_position: Some(2),
                model_json: Some("\"model\"".into()),
            }]
        );
        store
            .with_board_write_for_test(|conn| {
                conn.execute(
                    "DELETE FROM agent_sidekick_work WHERE request_id='request'",
                    [],
                )
            })
            .unwrap();
        assert!(store.agent_sidekick_sessions("request").unwrap().is_empty());
    }

    #[test]
    fn unchanged_sidekick_binding_repairs_missing_attribution() {
        let dir = crate::ScratchDir::new("sidekick-binding-attribution");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "details-attribution",
            dir.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        store
            .record_agent_sidekick_request(
                "request",
                "agent",
                "title",
                None,
                r#"[{"explore":"prompt"}]"#,
                1,
            )
            .unwrap();
        store.with_conn(|conn| conn.execute_batch(
            "INSERT INTO agent_sidekick_task_session(request_id,session_id,task_position,model_json,session_order)
             VALUES ('request','lane',1,'{}',1);",
        )).unwrap();
        let before = store.attribution_read(0, 100).unwrap().facts.len();
        store
            .bind_agent_sidekick_task_session("request", 1, "lane", "{}")
            .unwrap();
        let after = store.attribution_read(0, 100).unwrap().facts;
        assert_eq!(after.len(), before + 1);
        assert_eq!(after[before].workload, "sidekick");
    }

    #[test]
    fn sidekick_detail_keeps_legacy_session_without_duplicating_a_task_binding() {
        let dir = crate::ScratchDir::new("sidekick-legacy-binding");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "details-legacy",
            dir.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        store
            .record_agent_sidekick_work("request", "agent", "title", 1)
            .unwrap();
        store
            .bind_agent_sidekick_work("request", "session", "\"model\"")
            .unwrap();
        assert_eq!(
            store.agent_sidekick_sessions("request").unwrap(),
            vec![SidekickSessionRow {
                session_id: "session".into(),
                task_position: None,
                model_json: Some("\"model\"".into()),
            }]
        );
        store
            .bind_agent_sidekick_task_session("request", 1, "session", "\"model\"")
            .unwrap();
        let rows = store.agent_sidekick_sessions("request").unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].task_position, Some(1));
    }

    #[test]
    fn agent_details_status_history_prunes_changes_by_count_and_age() {
        let dir = crate::ScratchDir::new("agent-details-history");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "details-history",
            dir.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        crate::agent_details_fixtures::seed(&store).unwrap();
        let owner = RoomIdentity::new("opencode", "head-a");
        let post = |text: &str, state: &str, send: &str, at| {
            store
                .board_owner_post(
                    &owner,
                    &BoardPostInput {
                        lane: BoardWriteLane::Status,
                        block_type: Some("status".into()),
                        rev: None,
                        props: Some(json!({"text":text,"state":state})),
                        text: None,
                        block_id: Some("status.main".into()),
                        send_id: send.into(),
                        now: Some(at),
                    },
                )
                .unwrap();
        };
        for i in 0..55 {
            post(
                &format!("Update {i}"),
                "working",
                &format!("post-{i}"),
                100 + i,
            );
        }
        let rows = store.agent_status_history("agent_aaaaaaaa", 200).unwrap();
        assert_eq!(rows.len(), 50);
        let stored_count: i64 = store
            .with_read(|c| {
                c.query_row(
                    "SELECT count(*) FROM agent_status_history WHERE agent_id='agent_aaaaaaaa'",
                    [],
                    |r| r.get(0),
                )
            })
            .unwrap();
        assert_eq!(
            stored_count, 50,
            "count pruning deletes stored rows, not just read results"
        );
        assert_eq!(rows[0].text.as_deref(), Some("Update 54"));
        assert_eq!(rows[49].text.as_deref(), Some("Update 5"));
        post("Update 54", "working", "duplicate", 201);
        assert_eq!(
            store.agent_status_history("agent_aaaaaaaa", 201).unwrap(),
            rows
        );
        post("Update 54", "waiting", "state-change", 202);
        assert_eq!(
            store.agent_status_history("agent_aaaaaaaa", 202).unwrap()[0]
                .state
                .as_deref(),
            Some("waiting")
        );
        let later = STATUS_MAX_AGE_MS + 203;
        post("Fresh update", "working", "after-fortnight", later);
        let rows = store.agent_status_history("agent_aaaaaaaa", later).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].text.as_deref(), Some("Fresh update"));
        let count: i64 = store
            .with_read(|c| {
                c.query_row("SELECT count(*) FROM agent_status_history", [], |r| {
                    r.get(0)
                })
            })
            .unwrap();
        assert_eq!(
            count, 1,
            "age pruning deletes stored rows, not just read results"
        );
        assert!(store
            .agent_status_history("agent_bbbbbbbb", later)
            .unwrap()
            .is_empty());
        let expired = later + STATUS_MAX_AGE_MS + 1;
        post("Fresh update", "working", "expired-duplicate-1", expired);
        post(
            "Fresh update",
            "working",
            "expired-duplicate-2",
            expired + 1,
        );
        assert!(store
            .agent_status_history("agent_aaaaaaaa", expired + 1)
            .unwrap()
            .is_empty());
        let update = prefrontal_core::rooms::types::BoardUpdateInput {
            ops: vec![
                json!({"op":"post","lane":"status","blockId":"status.main","sendId":"batch-status","kind":"status","props":{"text":"Fresh update","state":"waiting"}}),
            ],
            now: Some(expired + 2),
        };
        assert_eq!(
            store
                .board_owner_update(&owner, &update)
                .unwrap()
                .refused_count,
            0
        );
        let rows = store
            .agent_status_history("agent_aaaaaaaa", expired + 2)
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].state.as_deref(), Some("waiting"));
    }
}

pub const STATUS_MAX_AGE_MS: i64 = 14 * 24 * 60 * 60 * 1_000;

#[derive(Debug, Clone)]
pub struct WorkRow {
    pub kind: String,
    pub id: String,
    pub title: String,
    pub status: String,
    pub model_json: Option<String>,
    pub started_at_ms: Option<i64>,
    pub ended_at_ms: Option<i64>,
    pub score: Option<i64>,
    pub task_id: Option<String>,
    pub broca_session: Option<String>,
    pub sort_at: i64,
    /// A title the caller supplied, when the source records one apart from
    /// `title`. Work items and manager tasks store only one title, so for them
    /// this repeats `title` and the reader decides whether it was derived.
    pub given_title: Option<String>,
    /// The full request text the work started with, when core stored it.
    pub prompt: Option<String>,
    /// The table and variety the row came from: `work_item`, `task`,
    /// `sidekick`, `sidekick_legacy`, a consult kind (`verdict`, `campaign`,
    /// `spec`).
    pub source: String,
    pub paused_at_ms: Option<i64>,
    pub paused_reason: Option<String>,
}

fn read_work_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<WorkRow> {
    Ok(WorkRow {
        kind: row.get(0)?,
        id: row.get(1)?,
        title: row.get(2)?,
        status: row.get(3)?,
        model_json: row.get(4)?,
        started_at_ms: row.get(5)?,
        ended_at_ms: row.get(6)?,
        score: row.get(7)?,
        task_id: row.get(8)?,
        broca_session: row.get(9)?,
        sort_at: row.get(10)?,
        given_title: row.get(11)?,
        prompt: row.get(12)?,
        source: row.get(13)?,
        paused_at_ms: row.get(15)?,
        paused_reason: row.get(16)?,
    })
}

#[derive(Debug)]
pub struct WorkParentRow {
    pub row: WorkRow,
    pub documents: Vec<Vec<u8>>,
}

/// A raw runner session used by a work row, independent of session registration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Execution {
    pub harness: String,
    pub runner: String,
    pub raw_session: String,
    pub execution_id: Option<String>,
    pub run_ids: Vec<String>,
    /// One-based lane task position in the stored sidekick request, if known.
    pub task_position: Option<u32>,
    pub route: Option<SidekickExecutionRoute>,
    /// The runner accepted release of this session, or reported it gone.
    pub released: bool,
}

#[derive(Default)]
pub struct ExecutionRead {
    pub executions: Vec<Execution>,
    /// All task links of an ended work item, including tasks without a session.
    pub linked_tasks: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub struct SidekickExecutionRoute {
    pub provider: String,
    pub model: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub variant: Option<String>,
}

fn read_sidekick_execution_route(
    row: &rusqlite::Row<'_>,
) -> rusqlite::Result<Option<SidekickExecutionRoute>> {
    for column in [9, 10] {
        if let Some(route) = row
            .get::<_, Option<String>>(column)?
            .and_then(|json| serde_json::from_str::<SidekickExecutionRoute>(&json).ok())
            .filter(|route| !route.provider.is_empty() && !route.model.is_empty())
        {
            return Ok(Some(route));
        }
    }
    let key: Option<String> = row.get(11)?;
    Ok(key.and_then(|json| {
        let key: String = serde_json::from_str(&json).ok()?;
        // Old keys do not distinguish a variant suffix from a slash in the model ID.
        let (provider, model) = key.split_once('/')?;
        (!provider.is_empty() && !model.is_empty()).then(|| SidekickExecutionRoute {
            provider: provider.to_owned(),
            model: model.to_owned(),
            variant: None,
        })
    }))
}

/// A task session and the runs admitted into it.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct TaskSessionExecution {
    pub raw_session: String,
    pub run_ids: Vec<String>,
}

/// Preserve retired sessions separately from the task's current run state.
/// Rows written before session history was recorded retain their single-session shape.
pub fn task_session_executions(session: &str, raw: Option<&str>) -> Vec<TaskSessionExecution> {
    let value = raw.and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok());
    task_session_executions_value(session, value.as_ref())
}

pub(crate) fn task_session_executions_value(
    session: &str,
    value: Option<&serde_json::Value>,
) -> Vec<TaskSessionExecution> {
    let mut sessions: Vec<TaskSessionExecution> = Vec::new();
    let history = value.and_then(|value| value["session_executions"].as_array());
    for entry in history.into_iter().flatten() {
        let Ok(entry) = serde_json::from_value::<TaskSessionExecution>(entry.clone()) else {
            continue;
        };
        if entry.raw_session.is_empty() || entry.raw_session == session {
            continue;
        }
        if let Some(existing) = sessions
            .iter_mut()
            .find(|s| s.raw_session == entry.raw_session)
        {
            for id in entry.run_ids {
                if !id.is_empty() && !existing.run_ids.contains(&id) {
                    existing.run_ids.push(id);
                }
            }
        } else {
            sessions.push(entry);
        }
    }
    let run_ids = execution_run_ids_value(value)
        .into_iter()
        .filter(|id| !sessions.iter().any(|s| s.run_ids.contains(id)))
        .collect();
    sessions.push(TaskSessionExecution {
        raw_session: session.to_owned(),
        run_ids,
    });
    sessions
}

#[cfg(test)]
fn execution_run_ids(raw: Option<&str>) -> Vec<String> {
    let value = raw.and_then(|raw| serde_json::from_str(raw).ok());
    execution_run_ids_value(value.as_ref())
}

fn execution_run_ids_value(value: Option<&serde_json::Value>) -> Vec<String> {
    let Some(value) = value else {
        return Vec::new();
    };
    let mut ids = Vec::new();
    let mut push = |id: Option<&str>| {
        if let Some(id) = id.filter(|id| !id.is_empty()) {
            if !ids.iter().any(|existing| existing == id) {
                ids.push(id.to_owned());
            }
        }
    };
    push(value["run_id"].as_str());
    push(value["mason_initial_run_id"].as_str());
    let active = value["active_run_id"].as_str();
    let latest = value["latest_run_id"].as_str();
    let anchors = value["mason_run_anchors"].as_object();
    let mut middle: Vec<_> = value["run_sends"]
        .as_object()
        .into_iter()
        .flat_map(|runs| runs.keys())
        .chain(anchors.into_iter().flat_map(|runs| runs.keys()))
        .filter(|id| Some(id.as_str()) != active && Some(id.as_str()) != latest)
        .collect();
    // Older snapshots can retain run ids without clocks. Keep those ids rather
    // than inventing timestamps, and use their ids as a deterministic fallback.
    middle.sort_by_key(|id| {
        (
            anchors
                .and_then(|anchors| anchors.get(*id))
                .and_then(|at| at.as_i64())
                .unwrap_or(i64::MAX),
            id.as_str(),
        )
    });
    for id in middle {
        push(Some(id));
    }
    push(active);
    push(latest);
    ids
}

#[derive(Debug, Clone)]
pub struct ClosedAskRow {
    pub ask_id: String,
    pub question: String,
    pub question_words: Option<prefrontal_core::causes::phrases::Text>,
    pub outcome: String,
    pub answer: Option<String>,
    pub closed_at_ms: i64,
    pub revision: i64,
    pub reopen_blocked: Option<&'static str>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SidekickSessionRow {
    pub session_id: String,
    /// One-based position in the request's task array, or absent for requests
    /// created before task sessions were recorded.
    pub task_position: Option<u32>,
    pub model_json: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StatusPost {
    pub text: Option<String>,
    pub state: Option<String>,
    pub at_ms: i64,
}

pub(crate) fn record_native_status_in_tx(
    conn: &Connection,
    agent: &str,
    props: &str,
    now: i64,
) -> rusqlite::Result<()> {
    let props: serde_json::Value = serde_json::from_str(props)
        .map_err(|err| rusqlite::Error::ToSqlConversionFailure(Box::new(err)))?;
    let text = props
        .get("text")
        .or_else(|| props.get("title"))
        .and_then(serde_json::Value::as_str);
    let state = props.get("state").and_then(serde_json::Value::as_str);
    record_status_in_tx(conn, agent, text, state, now, || {
        conn.query_row(
        "SELECT COALESCE(json_extract(props,'$.text'),json_extract(props,'$.title')),
                json_extract(props,'$.state')
         FROM board_block WHERE agent=?1 AND lane='status' AND kind='status' AND retired_at IS NULL",
        [agent], |r| Ok((r.get(0)?, r.get(1)?)),
    ).optional()
    })
}

pub(crate) fn record_legacy_status_in_tx(
    conn: &Connection,
    agent: &str,
    room_id: &str,
    text: Option<&str>,
    state: Option<&str>,
    now: i64,
) -> rusqlite::Result<()> {
    record_status_in_tx(conn, agent, text, state, now, || {
        conn.query_row(
        "SELECT COALESCE(json_extract(body_json,'$.props.text'),json_extract(body_json,'$.props.title')),
                json_extract(body_json,'$.props.state')
         FROM board_live_blocks WHERE room_id=?1 AND lane='status'
           AND json_extract(body_json,'$.kind')='status'
         ORDER BY last_event_seq DESC LIMIT 1",
        [room_id], |r| Ok((r.get(0)?,r.get(1)?)),
    ).optional()
    })
}

/// Called before replacing the board status, including pruning on duplicate posts.
fn record_status_in_tx(
    conn: &Connection,
    agent: &str,
    text: Option<&str>,
    state: Option<&str>,
    now: i64,
    last_status: impl FnOnce() -> rusqlite::Result<Option<(Option<String>, Option<String>)>>,
) -> rusqlite::Result<()> {
    let previous = conn
        .query_row(
            "SELECT text,state FROM agent_status_history WHERE agent_id=?1
         ORDER BY at_ms DESC,id DESC LIMIT 1",
            [agent],
            |row| {
                Ok((
                    row.get::<_, Option<String>>(0)?,
                    row.get::<_, Option<String>>(1)?,
                ))
            },
        )
        .optional()?;
    // History can age out while the board still holds the unchanged latest post.
    let previous = match previous {
        Some(previous) => Some(previous),
        None => last_status()?,
    };
    if previous.as_ref().map(|(t, s)| (t.as_deref(), s.as_deref())) != Some((text, state)) {
        conn.execute(
            "INSERT INTO agent_status_history(agent_id,text,state,at_ms) VALUES(?1,?2,?3,?4)",
            params![agent, text, state, now],
        )?;
    }
    conn.execute(
        "DELETE FROM agent_status_history WHERE agent_id=?1 AND
         (at_ms < ?2 OR id NOT IN (SELECT id FROM agent_status_history WHERE agent_id=?1
          ORDER BY at_ms DESC,id DESC LIMIT 50))",
        params![agent, now.saturating_sub(STATUS_MAX_AGE_MS)],
    )?;
    Ok(())
}

impl AlfonsoCoreStore {
    /// Fetch execution identities for a bounded page in one batch, in row order.
    /// These are runner-local sessions, not Entorhinal's registered identities.
    pub fn agent_details_executions(
        &self,
        rows: &[WorkRow],
    ) -> Result<Vec<Vec<Execution>>, CoreStoreError> {
        self.read_agent_details_executions(&rows.iter().collect::<Vec<_>>(), false)
            .map(|reads| reads.into_iter().map(|read| read.executions).collect())
    }

    /// Read execution rows and the links that validate them in the same snapshot.
    pub fn agent_details_executions_with_links(
        &self,
        rows: &[&WorkRow],
    ) -> Result<Vec<ExecutionRead>, CoreStoreError> {
        self.read_agent_details_executions(rows, true)
    }

    fn read_agent_details_executions(
        &self,
        rows: &[&WorkRow],
        track_links: bool,
    ) -> Result<Vec<ExecutionRead>, CoreStoreError> {
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        let requested: Vec<_> = rows
            .iter()
            .map(|row| serde_json::json!({"source":row.source,"id":row.id}))
            .collect();
        let requested = serde_json::to_string(&requested).unwrap();
        self.with_read(|conn| {
            let mut result: Vec<_> = (0..rows.len()).map(|_| ExecutionRead::default()).collect();
            if track_links && rows.iter().any(|row| row.source == "work_item" && row.ended_at_ms.is_some()) {
                let mut links = conn.prepare_cached(
                    "SELECT j.key,x.background_task_id FROM json_each(?1) j
                     CROSS JOIN work_item_executions x ON x.work_item_id=json_extract(j.value,'$.id')
                     WHERE json_extract(j.value,'$.source')='work_item'",
                )?;
                let mut links = links.query([&requested])?;
                while let Some(link) = links.next()? {
                    let index: usize = crate::sql_int::get(link, 0)?;
                    if rows[index].ended_at_ms.is_some() {
                        result[index].linked_tasks.push(link.get(1)?);
                    }
                }
            }
            let mut statement = conn.prepare(include_str!("agent_details_executions.sql"))?;
            let mut query = statement.query([&requested])?;
            while let Some(row) = query.next()? {
                let index: usize = crate::sql_int::get(row, 0)?;
                let runner: String = row.get(1)?;
                let session: String = row.get(2)?;
                let runs: Option<String> = row.get(3)?;
                let observations: Option<String> = row.get(5)?;
                let harness: String = row.get(6)?;
                let execution_id: Option<String> = row.get(7)?;
                let released_sessions: String = row.get(8)?;
                let released_sessions: Vec<String> = serde_json::from_str(&released_sessions)
                    .map_err(|error| {
                        rusqlite::Error::FromSqlConversionFailure(
                            8,
                            rusqlite::types::Type::Text,
                            Box::new(error),
                        )
                    })?;
                let placement = prefrontal_core::manager::substrate::WorkerPlacement::new(
                    &runner,
                    Some(&harness),
                );
                let mut runs = runs
                    .as_deref()
                    .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok());
                if let Some(value) = runs.as_mut() {
                    crate::task_run_observation::merge(value, observations.as_deref());
                }
                let task_position = row.get(4)?;
                let route = read_sidekick_execution_route(row)?;
                for execution in task_session_executions_value(&session, runs.as_ref()) {
                    let released = released_sessions.contains(&execution.raw_session);
                    if let Some(existing) = result[index].executions.iter_mut().find(|existing| {
                        existing.runner == placement.module
                            && existing.harness == placement.harness
                            && existing.raw_session == execution.raw_session
                            && existing.execution_id == execution_id
                    }) {
                        existing.released |= released;
                        for id in execution.run_ids {
                            if !existing.run_ids.contains(&id) {
                                existing.run_ids.push(id);
                            }
                        }
                    } else {
                        result[index].executions.push(Execution {
                            runner: placement.module.clone(),
                            harness: placement.harness.clone(),
                            raw_session: execution.raw_session,
                            execution_id: execution_id.clone(),
                            run_ids: execution.run_ids,
                            task_position,
                            route: route.clone(),
                            released,
                        });
                    }
                }
            }
            Ok(result)
        })
        .map_err(|e| CoreStoreError::new(e.to_string()))
    }

    pub fn lose_agent_sidekick_work_on_boot(
        &self,
        now: i64,
        retained: &[String],
    ) -> Result<(), CoreStoreError> {
        let retained =
            serde_json::to_string(retained).map_err(|e| CoreStoreError::new(e.to_string()))?;
        self.with_conn(|c| {
            c.execute(LOSE_RUNNING_SIDEKICKS_SQL, params![now, retained])?;
            Ok(())
        })
    }
    pub fn record_agent_work_session(&self, session: &str, now: i64) -> Result<(), CoreStoreError> {
        self.with_conn(|c| {
            // Re-registration renews the binding; an old receipt must not age out a fresh success.
            c.execute("INSERT INTO agent_registered_work_session(session,registered_at_ms) VALUES(?1,?2)
                ON CONFLICT(session) DO UPDATE SET registered_at_ms=MAX(registered_at_ms,excluded.registered_at_ms)",params![session,now])?;
            Ok(())
        })
    }

    pub fn agent_work_session_registered(&self, session: &str) -> Result<bool, CoreStoreError> {
        self.with_read(|c| {
            c.query_row(
                "SELECT EXISTS(SELECT 1 FROM agent_registered_work_session WHERE session=?1)",
                [session],
                |r| r.get(0),
            )
        })
        .map_err(|e| CoreStoreError::new(e.to_string()))
    }
    pub fn agent_details_work(
        &self,
        agent: &str,
        before: Option<(i64, &str, &str)>,
        limit: usize,
    ) -> Result<Vec<WorkRow>, CoreStoreError> {
        self.agent_details_work_filtered(agent, None, before, limit)
    }

    pub fn agent_details_work_row(
        &self,
        id: &str,
    ) -> Result<Option<(WorkRow, Option<String>)>, CoreStoreError> {
        let null = rusqlite::types::Null;
        self.with_read(|conn| {
            conn.query_row(
                concat!(
                    include_str!("agent_details_row_candidates.sql"),
                    include_str!("agent_details_owned_work.sql"),
                    "SELECT * FROM work"
                ),
                params![id, null, null, null, null, null],
                |row| {
                    let agent: Option<String> = row.get("agent_id")?;
                    Ok((read_work_row(row)?, agent))
                },
            )
            .optional()
        })
        .map_err(|e| CoreStoreError::new(e.to_string()))
    }

    /// The agent that delegated a `work.row` row, for the app's `ownerAgentId`.
    /// A worker task or head-launched item names its launcher (the task owner
    /// [`Self::is_task_launcher`] reads); a campaign slice names its campaign's
    /// owner even when a launcher ran the slice; a sidekick names the agent
    /// that launched the request; a consult names the agent that started it.
    /// Module or operator launches have no agent and yield `None`.
    pub fn agent_details_work_row_owner(
        &self,
        row: &WorkRow,
    ) -> Result<Option<String>, CoreStoreError> {
        let owner = match row.source.as_str() {
            "task" => row
                .task_id
                .as_deref()
                .map(|task| self.work_owner_agent("task", task))
                .transpose()?
                .flatten(),
            "work_item" => self.work_item_delegating_agent(&row.id)?,
            "sidekick" | "sidekick_legacy" => self
                .with_read(|conn| {
                    conn.query_row(
                        "SELECT agent_id FROM agent_sidekick_work WHERE request_id=?1",
                        [row.id.as_str()],
                        |r| r.get::<_, Option<String>>(0),
                    )
                })
                .map_err(|e| CoreStoreError::new(e.to_string()))?,
            "verdict" | "campaign" | "spec" => self.work_owner_agent("consult", &row.id)?,
            _ => None,
        };
        Ok(owner.filter(|agent| !agent.is_empty()))
    }

    pub fn work_owner_agent(&self, kind: &str, id: &str) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT agent_id FROM work_owner WHERE kind=?1 AND id=?2",
                rusqlite::params![kind, id],
                |row| row.get(0),
            )
            .optional()
        })
        .map_err(|e| CoreStoreError::new(e.to_string()))
    }

    /// A campaign slice names its campaign's owner; any other item names the
    /// launcher of its first execution, falling back to the item's own owner
    /// when nothing has executed it yet.
    fn work_item_delegating_agent(&self, id: &str) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|conn| {
            let campaign: Option<String> = conn
                .query_row(
                    "SELECT campaign_id FROM work_items WHERE id=?1",
                    [id],
                    |row| row.get(0),
                )
                .optional()?
                .flatten();
            if let Some(campaign) = campaign {
                return conn
                    .query_row(
                        "SELECT agent_id FROM work_owner WHERE kind='consult' AND id=?1",
                        [campaign],
                        |row| row.get::<_, Option<String>>(0),
                    )
                    .optional()
                    .map(|owner| owner.flatten());
            }
            // Adopted links are retained for review, not ownership: like the
            // row lookup, only a non-adopted execution names a launcher.
            let task: Option<String> = conn
                .query_row(
                    "SELECT background_task_id FROM work_item_executions WHERE work_item_id=?1 AND adoption_state IS NULL ORDER BY created_at,id LIMIT 1",
                    [id],
                    |row| row.get(0),
                )
                .optional()?
                .flatten();
            if let Some(task) = task {
                return conn
                    .query_row(
                        "SELECT agent_id FROM work_owner WHERE kind='task' AND id=?1",
                        [task],
                        |row| row.get::<_, Option<String>>(0),
                    )
                    .optional()
                    .map(|owner| owner.flatten());
            }
            conn.query_row(
                "SELECT agent_id FROM work_owner WHERE kind='item' AND id=?1",
                [id],
                |row| row.get::<_, Option<String>>(0),
            )
            .optional()
            .map(|owner| owner.flatten())
        })
        .map_err(|e| CoreStoreError::new(e.to_string()))
    }

    /// Parents are resolved independently of pagination and kind filters, but
    /// must pass the same ownership and visibility rules as ordinary work rows.
    pub fn agent_details_parents(
        &self,
        agent: &str,
        rows: &[WorkRow],
    ) -> Result<Vec<Option<WorkParentRow>>, CoreStoreError> {
        let requested: Vec<_> = rows
            .iter()
            .map(|r| serde_json::json!({"source":r.source,"id":r.id}))
            .collect();
        let mut parents: Vec<_> = (0..rows.len()).map(|_| None).collect();
        if rows.is_empty() {
            return Ok(parents);
        }
        self.with_read(|conn| {
            let mut statement = conn.prepare(concat!(
                include_str!("agent_details_parent_candidates.sql"),
                include_str!("agent_details_owned_work.sql"),
                include_str!("agent_details_parents.sql")
            ))?;
            let entries = statement.query_map(
                params![
                    serde_json::to_string(&[agent]).unwrap(),
                    serde_json::to_string(&requested).unwrap(),
                    Option::<i64>::None,
                    Option::<i64>::None,
                    Option::<i64>::None,
                    Option::<String>::None
                ],
                |row| {
                    let ordinal: usize = crate::sql_int::get(row, 0)?;
                    let parent = WorkParentRow {
                        row: WorkRow {
                            kind: row.get(1)?,
                            id: row.get(2)?,
                            title: row.get(3)?,
                            status: row.get(4)?,
                            model_json: row.get(5)?,
                            started_at_ms: row.get(6)?,
                            ended_at_ms: row.get(7)?,
                            score: row.get(8)?,
                            task_id: row.get(9)?,
                            broca_session: row.get(10)?,
                            sort_at: row.get(11)?,
                            given_title: row.get(12)?,
                            prompt: row.get(13)?,
                            source: row.get(14)?,
                            paused_at_ms: row.get(18)?,
                            paused_reason: row.get(19)?,
                        },
                        documents: (15..18)
                            .map(|i| row.get::<_, Option<Vec<u8>>>(i))
                            .collect::<rusqlite::Result<Vec<_>>>()?
                            .into_iter()
                            .flatten()
                            .collect(),
                    };
                    Ok((ordinal, parent))
                },
            )?;
            let mut ambiguous = std::collections::HashSet::new();
            for entry in entries {
                let (ordinal, parent) = entry?;
                if parents[ordinal].is_some() {
                    ambiguous.insert(ordinal);
                }
                parents[ordinal] = Some(parent);
            }
            // Conflicting retained caller links cannot establish one parent.
            for ordinal in ambiguous {
                parents[ordinal] = None;
            }
            Ok(())
        })
        .map_err(|e| CoreStoreError::new(e.to_string()))?;
        Ok(parents)
    }

    pub fn agent_details_work_filtered(
        &self,
        agent: &str,
        kinds: Option<&[String]>,
        before: Option<(i64, &str, &str)>,
        limit: usize,
    ) -> Result<Vec<WorkRow>, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare(HISTORY_PAGE_SQL)?
                .query_map(
                    params![
                        serde_json::to_string(&[agent]).unwrap(),
                        before.map(|c| c.0),
                        before.map(|c| c.1),
                        before.map(|c| c.2),
                        limit as i64,
                        kinds.map(|k| serde_json::to_string(k).unwrap())
                    ],
                    read_work_row,
                )?
                .collect()
        })
        .map_err(|e| CoreStoreError::new(e.to_string()))
    }

    /// The agent's work rows that are executing now, newest start first, under
    /// the same rule [`Self::agent_details_running_counts`] counts: only the
    /// rows that method puts in its per-kind counts are listed. `kinds`, when
    /// given, narrows the list without changing the rule; the running counts
    /// stay unfiltered.
    pub fn agent_details_running_work(
        &self,
        agent: &str,
        kinds: Option<&[String]>,
        limit: usize,
    ) -> Result<Vec<WorkRow>, CoreStoreError> {
        self.agent_details_live_work(RUNNING_PAGE_SQL, agent, kinds, limit)
    }

    /// Owner-paused work remains visible independently of the paginated history.
    pub fn agent_details_paused_work(
        &self,
        agent: &str,
        kinds: Option<&[String]>,
        limit: usize,
    ) -> Result<Vec<WorkRow>, CoreStoreError> {
        self.agent_details_live_work(PAUSED_PAGE_SQL, agent, kinds, limit)
    }

    pub fn agent_details_waiting_work(
        &self,
        agent: &str,
        kinds: Option<&[String]>,
        limit: usize,
    ) -> Result<Vec<WorkRow>, CoreStoreError> {
        self.agent_details_live_work(WAITING_PAGE_SQL, agent, kinds, limit)
    }

    fn agent_details_live_work(
        &self,
        sql: &str,
        agent: &str,
        kinds: Option<&[String]>,
        limit: usize,
    ) -> Result<Vec<WorkRow>, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare(sql)?
                .query_map(
                    params![
                        serde_json::to_string(&[agent]).unwrap(),
                        None::<i64>,
                        None::<String>,
                        None::<String>,
                        limit as i64,
                        kinds.map(|k| serde_json::to_string(k).unwrap()),
                        "running"
                    ],
                    read_work_row,
                )?
                .collect()
        })
        .map_err(|e| CoreStoreError::new(e.to_string()))
    }

    pub fn agent_details_work_counts(
        &self,
        agent: &str,
    ) -> Result<BTreeMap<String, i64>, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare(include_str!("agent_details_history_counts.sql"))?
                .query_map([serde_json::to_string(&[agent]).unwrap()], |row| {
                    Ok((row.get(0)?, row.get(1)?))
                })?
                .collect()
        })
        .map_err(|e| CoreStoreError::new(e.to_string()))
    }

    pub fn agent_details_active_counts(
        &self,
        agent: &str,
    ) -> Result<BTreeMap<String, i64>, CoreStoreError> {
        self.agent_details_state_counts(ACTIVE_COUNTS_SQL, agent)
    }

    /// Per-kind counts of the agent's work that is executing now: a subset of
    /// [`Self::agent_details_active_counts`] that leaves out queued, unstarted,
    /// detached and owner-waiting rows. `agent_details_running_counts.sql`
    /// names the states each source counts.
    pub fn agent_details_running_counts(
        &self,
        agent: &str,
    ) -> Result<BTreeMap<String, i64>, CoreStoreError> {
        self.with_read(|conn| {
            Ok(running_counts_in(conn, &[agent])?
                .remove(agent)
                .unwrap_or_default())
        })
        .map_err(|e| CoreStoreError::new(e.to_string()))
    }

    /// Per-kind owner-pause counts, separate from workers executing now.
    pub fn agent_details_paused_counts(
        &self,
        agent: &str,
    ) -> Result<BTreeMap<String, i64>, CoreStoreError> {
        self.agent_details_state_counts(PAUSED_COUNTS_SQL, agent)
    }

    pub fn agent_details_waiting_counts(
        &self,
        agent: &str,
    ) -> Result<BTreeMap<String, i64>, CoreStoreError> {
        self.with_read(|conn| {
            Ok(waiting_counts_in(conn, &[agent])?
                .remove(agent)
                .unwrap_or_default())
        })
    }

    fn agent_details_state_counts(
        &self,
        sql: &str,
        agent: &str,
    ) -> Result<BTreeMap<String, i64>, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare(sql)?
                .query_map(
                    params![
                        serde_json::to_string(&[agent]).unwrap(),
                        None::<i64>,
                        None::<String>,
                        None::<String>,
                        None::<i64>,
                        None::<String>,
                        "active"
                    ],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )?
                .collect()
        })
        .map_err(|e| CoreStoreError::new(e.to_string()))
    }

    pub fn agent_details_ephemeral_registered(
        &self,
        bound_session: &str,
    ) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM entorhinal_ephemeral_session WHERE session=?1 AND incarnation!='backfill')",
            [bound_session], |r| r.get(0),
        )).map_err(|e| CoreStoreError::new(e.to_string()))
    }

    pub fn agent_details_closed_asks(
        &self,
        agent: &str,
        before: Option<(i64, &str)>,
        limit: usize,
    ) -> Result<Vec<ClosedAskRow>, CoreStoreError> {
        self.with_read(|conn| {
            let mut rows = conn
                .prepare(CLOSED_ASKS_SQL)?
                .query_map(
                    params![
                        agent,
                        before.map(|c| c.0),
                        before.map(|c| c.1),
                        limit as i64
                    ],
                    |row| {
                        Ok(ClosedAskRow {
                            ask_id: row.get(0)?,
                            question: row.get(1)?,
                            question_words: row
                                .get::<_, Option<String>>(5)?
                                .and_then(|words| serde_json::from_str(&words).ok()),
                            outcome: row.get(2)?,
                            answer: row.get(3)?,
                            closed_at_ms: row.get(4)?,
                            revision: row.get(6)?,
                            reopen_blocked: None,
                        })
                    },
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            if !rows.is_empty() {
                let ids = serde_json::json!(rows.iter().map(|row| &row.ask_id).collect::<Vec<_>>());
                let mut blocks = crate::ask::open_again::reopen_blocks_in(conn, &ids.to_string())?;
                for row in &mut rows {
                    row.reopen_blocked = blocks.remove(&row.ask_id).flatten();
                }
            }
            Ok(rows)
        })
        .map_err(|e| CoreStoreError::new(e.to_string()))
    }

    pub fn record_agent_sidekick_work(
        &self,
        id: &str,
        agent: &str,
        title: &str,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            if tx.execute("INSERT OR IGNORE INTO agent_sidekick_work(request_id,agent_id,title,status,started_at_ms) VALUES(?1,?2,?3,'running',?4)", params![id,agent,title,now])? == 1 {
                crate::attribution::jobs::start_sidekick(&tx, id, now)?;
            }
            tx.commit()
        })
    }

    /// A module request is not agent work; the calling session is separate
    /// from the lane sessions attached to the request.
    pub fn record_module_sidekick_request(
        &self,
        id: &str,
        caller: ModuleSidekickCaller<'_>,
        title: &str,
        caller_title: Option<&str>,
        request: &str,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            tx.execute(
                "INSERT INTO agent_sidekick_work(request_id,module_id,caller_session,title,caller_title,request,status,started_at_ms,
                  caller_runner,caller_harness,caller_project_id)
                 VALUES(?1,?2,?3,?4,?5,?6,'running',?7,?8,?9,?10)",
                params![id,caller.module_id,caller.session,title,caller_title,request,now,
                    caller.placement.module,caller.placement.harness,caller.project_id],
            )?;
            crate::attribution::jobs::start_sidekick(&tx, id, now)?;
            tx.commit()
        })
    }

    /// Records a sidekick request with its full text and the caller's own
    /// title, if any. `title` is the display title derived when the request
    /// started.
    pub fn record_agent_sidekick_request(
        &self,
        id: &str,
        agent: &str,
        title: &str,
        caller_title: Option<&str>,
        request: &str,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            if tx.execute("INSERT OR IGNORE INTO agent_sidekick_work(request_id,agent_id,title,caller_title,request,status,started_at_ms) VALUES(?1,?2,?3,?4,?5,'running',?6)", params![id,agent,title,caller_title,request,now])? == 1 {
                crate::attribution::jobs::start_sidekick(&tx, id, now)?;
            }
            tx.commit()
        })
    }

    /// Stored campaign documents to take a display title from.
    /// `source` is a [`WorkRow::source`]; only spec
    /// campaigns store documents, so other sources return nothing. Files on
    /// disk are never read: the draft a campaign was fired with may be gone.
    pub fn agent_details_campaign_documents(
        &self,
        source: &str,
        id: &str,
    ) -> Result<Vec<Vec<u8>>, CoreStoreError> {
        let sql = match source {
            "spec" => "SELECT draft_bytes FROM spec_draft_snapshot WHERE consult_id=?1",
            _ => return Ok(Vec::new()),
        };
        self.with_read(|conn| {
            conn.prepare(sql)?
                .query_map([id], |row| row.get(0))?
                .collect()
        })
        .map_err(|e| CoreStoreError::new(e.to_string()))
    }

    pub fn bind_agent_sidekick_work(
        &self,
        id: &str,
        session: &str,
        model: &str,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let changed = tx.execute(
                "UPDATE agent_sidekick_work SET session_id=?2,model_json=?3 WHERE request_id=?1",
                params![id, session, model],
            )?;
            if changed == 1 {
                if let Some(fact) =
                    crate::attribution::sidekick_fact(&tx, id, session, crate::now_ms())?
                {
                    crate::attribution::insert(&tx, fact)?;
                }
            }
            tx.commit()
        })
    }

    /// Associates each session, including sessions for review groups and route
    /// retries, with its one-based position in the request's task array.
    /// Opening order is retained within each task; rebinding cannot move a session.
    pub fn bind_agent_sidekick_task_session(
        &self,
        id: &str,
        task_position: u32,
        session: &str,
        model: &str,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let tx=conn.unchecked_transaction()?;
            let n=tx.execute(
                "INSERT INTO agent_sidekick_task_session(request_id,session_id,task_position,model_json,session_order)
                 VALUES (?1,?2,?3,?4,(SELECT COALESCE(MAX(session_order),0)+1
                     FROM agent_sidekick_task_session WHERE request_id=?1 AND task_position=?3))
                 ON CONFLICT(request_id,session_id) DO UPDATE SET model_json=excluded.model_json
                  WHERE task_position=excluded.task_position AND model_json IS NOT excluded.model_json",
                params![id, session, task_position, model],
            )?;
            if n==0 && !tx.prepare(
                "SELECT 1 FROM agent_sidekick_task_session
                 WHERE request_id=?1 AND session_id=?2 AND task_position=?3"
            )?.exists(params![id, session, task_position])? {
                return Err(rusqlite::Error::InvalidQuery);
            }
            if let Some(fact)=crate::attribution::sidekick_fact(&tx,id,session,crate::now_ms())? {
                crate::attribution::insert(&tx,fact)?;
            }
            tx.commit()
        }).map_err(|e| CoreStoreError::new(e.to_string()))
    }

    /// Lists a request's task sessions and any existing request-level session.
    /// A session recorded without a task binding has no task position.
    pub fn agent_sidekick_sessions(
        &self,
        id: &str,
    ) -> Result<Vec<SidekickSessionRow>, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare(
                "SELECT session_id,task_position,model_json FROM agent_sidekick_task_session WHERE request_id=?1
                 UNION ALL
                 SELECT session_id,NULL,model_json FROM agent_sidekick_work w
                 WHERE request_id=?1 AND session_id IS NOT NULL AND NOT EXISTS (
                     SELECT 1 FROM agent_sidekick_task_session s WHERE s.request_id=w.request_id AND s.session_id=w.session_id
                 ) ORDER BY task_position,session_id",
            )?.query_map([id], |row| Ok(SidekickSessionRow {
                session_id: row.get(0)?,
                task_position: row.get(1)?,
                model_json: row.get(2)?,
            }))?.collect()
        }).map_err(|e| CoreStoreError::new(e.to_string()))
    }

    /// Recovery journals for sessions whose first send was durably prepared.
    pub fn sidekick_lane_journals(
        &self,
        id: &str,
    ) -> Result<Vec<(String, String)>, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare("SELECT session_id,resume_json FROM agent_sidekick_task_session WHERE request_id=?1 AND resume_json IS NOT NULL ORDER BY task_position,session_order")?
                .query_map([id], |r| Ok((r.get(0)?, r.get(1)?)))?.collect()
        }).map_err(|e| CoreStoreError::new(e.to_string()))
    }

    /// The journal must exist before sending; subsequent updates replace only
    /// turn receipts, leaving submissions written by tool handlers intact.
    pub fn save_sidekick_lane_journal(
        &self,
        id: &str,
        session: &str,
        journal: &str,
        completed_turn: bool,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let changed = tx.execute("UPDATE agent_sidekick_task_session
                SET resume_json=CASE
                      WHEN resume_json IS NULL AND NOT ?4 THEN ?3
                      WHEN resume_json IS NULL THEN json_set(?3,'$.submitted',NULL)
                      WHEN ?4 THEN json_set(resume_json,'$.turns',json_extract(?3,'$.turns'),'$.submitted',NULL)
                      ELSE json_set(resume_json,'$.turns',json_extract(?3,'$.turns')) END,
                    journal_retention=CASE WHEN journal_retention=2 THEN 1 ELSE journal_retention END
                WHERE request_id=?1 AND session_id=?2", params![id,session,journal,completed_turn])?;
            if changed != 1 { return Err(rusqlite::Error::QueryReturnedNoRows); }
            if let Some(fact)=crate::attribution::sidekick_fact(&tx,id,session,crate::now_ms())? {
                let journal: serde_json::Value=serde_json::from_str(journal).map_err(|error|rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
                let runs = journal["turns"].as_array().into_iter().flatten()
                    .filter_map(|turn| turn["run_id"].as_str());
                crate::attribution::record_unattributed_runs(&tx, fact, runs)?;
            }
            tx.commit()?;
            Ok(())
        }).map_err(|e| CoreStoreError::new(e.to_string()))
    }

    /// Keep the provider-tool submission before acknowledging it to Broca.
    pub fn save_sidekick_lane_submit(
        &self,
        session: &str,
        arguments: &str,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute("UPDATE agent_sidekick_task_session
                SET resume_json=json_set(resume_json,'$.submitted',json(?2),'$.submit_count',COALESCE(json_extract(resume_json,'$.submit_count'),0)+1),
                    journal_retention=CASE WHEN journal_retention=2 THEN 1 ELSE journal_retention END
                WHERE session_id=?1 AND resume_json IS NOT NULL", params![session,arguments])?;
            Ok(())
        }).map_err(|e| CoreStoreError::new(e.to_string()))
    }

    /// First completed task wins, even if completion races shutdown or another
    /// recovery pass. Store it on the task's first session rather than duplicate
    /// the answer on every route attempt.
    /// A review that finds nothing to inspect can answer without opening a session.
    /// It updates zero rows on purpose: recovery can cheaply compute that answer again.
    pub fn record_sidekick_lane_answer(
        &self,
        id: &str,
        position: u32,
        answer: &str,
    ) -> Result<(), CoreStoreError> {
        let answered = serde_json::from_str::<serde_json::Value>(answer)
            .ok()
            .map(|receipt| receipt["answered"] == true);
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let sessions = tx.prepare(
                "UPDATE agent_sidekick_task_session SET answer_json=?3 WHERE request_id=?1 AND task_position=?2
                 AND session_order=(SELECT MIN(session_order) FROM agent_sidekick_task_session WHERE request_id=?1 AND task_position=?2)
                 AND NOT EXISTS(SELECT 1 FROM agent_sidekick_task_session s
                                JOIN agent_sidekick_session_outcome o USING (request_id, session_id)
                                WHERE s.request_id=?1 AND s.task_position=?2)
                 AND NOT EXISTS(SELECT 1 FROM awaited_work WHERE module_id='prefrontal' AND work_key=?1 AND state='cancelled')
                 AND NOT EXISTS(SELECT 1 FROM agent_sidekick_work WHERE request_id=?1 AND status='cancelled')
                 RETURNING session_id",
            )?.query_map(params![id, position, answer], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            for session in sessions {
                tx.execute(
                    "INSERT INTO agent_sidekick_session_outcome(request_id, session_id, answered) VALUES (?1, ?2, ?3)",
                    params![id, session, answered],
                )?;
            }
            tx.commit()
        })
    }

    pub fn sidekick_lane_answer(
        &self,
        id: &str,
        position: u32,
    ) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|conn| conn.query_row("SELECT answer_json FROM agent_sidekick_task_session WHERE request_id=?1 AND task_position=?2 AND answer_json IS NOT NULL LIMIT 1", params![id,position], |r| r.get(0)).optional())
            .map_err(|e| CoreStoreError::new(e.to_string()))
    }

    pub fn finish_agent_sidekick_work(
        &self,
        id: &str,
        status: &str,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE agent_sidekick_work SET status=?2,ended_at_ms=?3 WHERE request_id=?1",
                params![id, status, now],
            )?;
            Ok(())
        })
    }

    /// When a research request ended, or `None` while it runs or once it is no
    /// longer on record.
    pub fn sidekick_work_ended_at(&self, id: &str) -> Result<Option<i64>, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT ended_at_ms FROM agent_sidekick_work WHERE request_id=?1",
                [id],
                |row| row.get::<_, Option<i64>>(0),
            )
            .optional()
            .map(Option::flatten)
        })
    }

    /// End the detail row of a resumed request, whose background item is settled
    /// already. If that item was cancelled, or its owner's session ended, before the
    /// answer came, the answer was dropped, and the detail row says so as well.
    pub fn finish_resumed_sidekick_work(
        &self,
        id: &str,
        status: &str,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE agent_sidekick_work SET ended_at_ms=?3, status=CASE
                    WHEN EXISTS(SELECT 1 FROM awaited_work
                        WHERE module_id='prefrontal' AND work_key=?1
                          AND state IN ('cancelled','session_ended'))
                    THEN 'cancelled' ELSE ?2 END
                 WHERE request_id=?1",
                params![id, status, now],
            )?;
            Ok(())
        })
    }

    pub fn agent_status_history(
        &self,
        agent: &str,
        now: i64,
    ) -> Result<Vec<StatusPost>, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare(
                "SELECT text,state,at_ms FROM agent_status_history WHERE agent_id=?1 AND at_ms>=?2
                 ORDER BY at_ms DESC,id DESC LIMIT 50",
            )?
            .query_map(
                params![agent, now.saturating_sub(STATUS_MAX_AGE_MS)],
                |row| {
                    Ok(StatusPost {
                        text: row.get(0)?,
                        state: row.get(1)?,
                        at_ms: row.get(2)?,
                    })
                },
            )?
            .collect()
        })
        .map_err(|e| CoreStoreError::new(e.to_string()))
    }
}

use prefrontal_core::rooms::types::RoomIdentity;
use serde_json::json;

use super::*;
use crate::agent_registry::AgentRole;
use crate::statement_count::counted;
use crate::{dev_descriptor, ScratchDir};

const AGENT: &str = "agent-a";
const CATALOG: &str = "@example/persona";
const LOCAL: &str = "local:triage";

fn store() -> AlfonsoCoreStore {
    let dir = ScratchDir::new("hire-start-status");
    let store = crate::open_migrated_for_tests(&dev_descriptor(
        "hire-start-status",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap()
    .with_test_scratch(dir);
    // The fleet read needs a committed placement for an agent with a project.
    store
        .replace_agent_placement(
            &serde_json::from_value(
                json!({"watermark":"1","last_success_ms":1,"lag_ms":0,"projects":[]}),
            )
            .unwrap(),
        )
        .unwrap();
    store
        .seed_board_agent_for_tests(
            AGENT,
            &RoomIdentity::new("opencode", "ses-a"),
            AgentRole::Head,
        )
        .unwrap();
    store
}

fn sql(store: &AlfonsoCoreStore, sql: &str) {
    store
        .with_board_write_for_test(|c| c.execute_batch(sql))
        .unwrap();
}

/// A hire of [`AGENT`] that failed at `step`.
fn failed(store: &AlfonsoCoreStore, key: &str, package: &str, step: HireStep, code: &str, at: i64) {
    let params = json!({"name":"A","persona":{"package":package}});
    failed_with(store, key, params, step, code, at);
}

fn failed_with(
    store: &AlfonsoCoreStore,
    key: &str,
    params: Value,
    step: HireStep,
    code: &str,
    at: i64,
) {
    let launch = HireLaunch {
        runner_module: "broca".into(),
        harness: "broca".into(),
        model: json!({"provider":"example","model":"example"}),
        bound_folder: "/work".into(),
    };
    store
        .register_hire_request(
            key,
            &params,
            &HirePlacement::WorkspaceHead("workspace-a".into()),
            Ok(&launch),
            at,
        )
        .unwrap();
    for done in [HireStep::B, HireStep::C, HireStep::D, HireStep::E] {
        store.checkpoint_hire_step(key, done, AGENT, at).unwrap();
        if step.predecessor() == Some(done) {
            break;
        }
    }
    store
        .record_hire_reply(key, &HireReply::failed(step, code, Some(AGENT.into())), at)
        .unwrap();
}

/// What both replies serve: the fleet row has to agree with `agent.details`.
fn status(store: &AlfonsoCoreStore) -> Option<(String, bool)> {
    let status = store.catalog_hire_start_status(AGENT).unwrap();
    let fleet = store
        .read_fleet_status(&Default::default(), None)
        .unwrap()
        .agents;
    if let Some(row) = fleet.iter().find(|row| row.agent_id == AGENT) {
        assert_eq!(row.start_status, status.clone().map(AppStartStatus::Hire));
    }
    status.map(|status| match status {
        CatalogHireStartStatus::StartFailed {
            failure, retrying, ..
        } => (failure.code, retrying),
        CatalogHireStartStatus::WaitingForPersona => ("waiting".into(), true),
        CatalogHireStartStatus::WaitsForModule(hold) => {
            panic!("no Fonso here is held for a module: {hold}")
        }
    })
}

fn failure(code: &str, retrying: bool) -> Option<(String, bool)> {
    Some((code.into(), retrying))
}

const BIND: &str = "INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,
    project_root,model_json,plan_json,plan_identity,created_at_ms,updated_at_ms)
    VALUES('agent-a','broca','broca','ses-a','/work','{}','{}','plan',1,1)";

#[test]
fn a_direct_hire_shows_a_failed_start_and_a_failed_first_message() {
    let start = store();
    failed(&start, "hire", CATALOG, HireStep::D, "start_failed", 1);
    assert_eq!(status(&start), failure("start_failed", true));
    sql(&start, BIND);
    assert_eq!(status(&start), None, "its chat was started another way");

    let note = store();
    failed(&note, "hire", CATALOG, HireStep::E, "note_failed", 1);
    sql(&note, BIND);
    assert_eq!(status(&note), failure("note_failed", true));

    let notice = store();
    failed(&notice, "hire", CATALOG, HireStep::F, "notice_failed", 1);
    assert_eq!(status(&notice), None, "the chat runs");
}

#[test]
fn a_retired_agent_and_an_older_hire_show_nothing() {
    let retired = store();
    failed(&retired, "hire", CATALOG, HireStep::D, "start_failed", 1);
    sql(
        &retired,
        "UPDATE agent SET terminal_reason='deleted',terminal_at_ms=2",
    );
    assert_eq!(status(&retired), None);

    let hired_again = store();
    failed(
        &hired_again,
        "first",
        CATALOG,
        HireStep::D,
        "start_failed",
        1,
    );
    failed(
        &hired_again,
        "second",
        CATALOG,
        HireStep::D,
        "runner_busy",
        2,
    );
    assert_eq!(status(&hired_again), failure("runner_busy", true));
    sql(
        &hired_again,
        "UPDATE hire_requests SET state='started' WHERE request_key='second'",
    );
    assert_eq!(status(&hired_again), None);
}

#[test]
fn a_direct_hire_is_retried_only_when_a_loop_goes_on_with_it() {
    let permanent = store();
    failed(
        &permanent,
        "hire",
        CATALOG,
        HireStep::D,
        "runner_unsupported",
        1,
    );
    assert_eq!(status(&permanent), failure("runner_unsupported", false));

    let local = store();
    failed(&local, "hire", LOCAL, HireStep::D, "start_failed", 1);
    assert_eq!(status(&local), failure("start_failed", false));
    sql(
        &local,
        "INSERT INTO catalog_cutover_pending_local_hire VALUES('hire')",
    );
    assert_eq!(status(&local), failure("start_failed", true));
}

#[test]
fn catalog_recovery_takes_a_hire_by_an_installed_personas_name_unless_an_approval_owns_it() {
    let recovered = |key: &str, params: Value| {
        let store = store();
        failed_with(&store, key, params, HireStep::D, "start_failed", 1);
        let pending = store.pending_catalog_hires().unwrap();
        assert_eq!(status(&store), failure("start_failed", !pending.is_empty()));
        !pending.is_empty()
    };
    for persona in [json!("swe-head"), json!(CATALOG), Value::Null] {
        assert!(recovered("hire", json!({"name":"A","persona":persona})));
        assert!(!recovered(
            "hire-ask:ask-1",
            json!({"name":"A","persona":persona})
        ));
        assert!(!recovered(
            "hire",
            json!({"name":"A","persona":persona,"proposal":"ask-1"})
        ));
    }
    assert!(recovered("hire", json!({"name":"A"})));
    let composed = json!({"name":"A","persona":{"compose":{"name":"local:triage"}}});
    assert!(!recovered("hire", composed));
}

#[test]
fn catalog_recovery_leaves_an_old_hire_without_an_agent_alone() {
    const HOUR: i64 = 60 * 60 * 1000;
    let store = store();
    let now: i64 = store
        .with_read(|c| c.query_row("SELECT unixepoch()*1000", [], |row| row.get(0)))
        .unwrap();
    let launch = HireLaunch {
        runner_module: "broca".into(),
        harness: "broca".into(),
        model: json!({"provider":"example","model":"example"}),
        bound_folder: "/work".into(),
    };
    for (key, params, at) in [
        (
            "by-name-old",
            json!({"persona":"swe-head"}),
            now - 30 * 24 * HOUR,
        ),
        ("by-name-today", json!({"persona":"swe-head"}), now - HOUR),
        ("default-old", json!({"name":"A"}), now - 30 * 24 * HOUR),
        ("default-today", json!({"name":"A"}), now - HOUR),
    ] {
        let placement = HirePlacement::WorkspaceHead("workspace-a".into());
        store
            .register_hire_request(key, &params, &placement, Ok(&launch), at)
            .unwrap();
    }
    let params = json!({"name":"A","persona":"swe-head"});
    failed_with(&store, "agent-old", params, HireStep::D, "start_failed", 1);
    let mut pending: Vec<_> = store
        .pending_catalog_hires()
        .unwrap()
        .into_iter()
        .map(|request| request.request_key)
        .collect();
    pending.sort();
    assert_eq!(pending, ["agent-old", "by-name-today", "default-today"]);
}

#[test]
fn an_approved_hire_is_retried_while_its_approval_allows_it() {
    const APPROVED: &str = "INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,question,asked_at,purpose,answer,answered_at)
            VALUES('ask-1','user','ses-b','Hire?',1,'hire_decision','Approve',1);
        INSERT INTO hire_decisions(ask_id,proposer,action_json,decision,attempts)
            VALUES('ask-1','agent-b','{\"action\":\"hire\",\"params\":{}}','Approve',9);";
    let local = store();
    sql(&local, APPROVED);
    failed(
        &local,
        "hire-ask:ask-1",
        LOCAL,
        HireStep::D,
        "start_failed",
        1,
    );
    assert_eq!(status(&local), failure("start_failed", true));
    sql(&local, "UPDATE hire_decisions SET attempts=10");
    assert_eq!(status(&local), failure("start_failed", false));
    sql(
        &local,
        "UPDATE hire_decisions SET attempts=9,outcome='start_failed'",
    );
    assert_eq!(status(&local), failure("start_failed", false));

    let catalog = store();
    failed(
        &catalog,
        "hire-ask:ask-1",
        CATALOG,
        HireStep::D,
        "start_failed",
        1,
    );
    assert_eq!(
        status(&catalog),
        failure("start_failed", false),
        "recovery needs the recorded approval"
    );
    sql(&catalog, APPROVED);
    // The catalog loop has no attempt limit and outlasts the approval.
    sql(
        &catalog,
        "UPDATE hire_decisions SET attempts=10,outcome='start_failed'",
    );
    assert_eq!(status(&catalog), failure("start_failed", true));

    let edited = store();
    failed(&edited, "app-key", LOCAL, HireStep::D, "start_failed", 1);
    sql(&edited, "INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,question,asked_at,purpose,answer,answered_at)
            VALUES('ask-1','user','ses-b','Hire?',1,'hire_decision','approved_with_changes',1);
        INSERT INTO hire_decisions(ask_id,proposer,action_json,decision,edited_request_key,attempts)
            VALUES('ask-1','agent-b','{\"action\":\"hire\",\"params\":{}}','approved_with_changes','app-key',1);");
    assert_eq!(status(&edited), failure("start_failed", true));
    sql(&edited, "UPDATE hire_decisions SET outcome='start_failed'");
    assert_eq!(status(&edited), failure("start_failed", false));
}

#[test]
fn a_deferred_start_waits_fails_and_settles() {
    for terminal in [false, true] {
        let store = store();
        failed(&store, "hire", CATALOG, HireStep::D, "start_failed", 1);
        assert!(store
            .prepare_deferred_catalog_hire_start("hire", AGENT, Some(CATALOG), None)
            .unwrap());
        store.defer_catalog_hire_start("hire", AGENT, 2).unwrap();
        assert_eq!(status(&store), Some(("waiting".into(), true)));
        store
            .record_deferred_catalog_hire_failure(
                "hire",
                AGENT,
                HireStep::D,
                &"runner_busy".into(),
                terminal,
                None,
                3,
            )
            .unwrap();
        assert_eq!(status(&store), failure("runner_busy", !terminal));
        if !terminal {
            store.finish_deferred_catalog_hire("hire", false).unwrap();
            assert_eq!(status(&store), None);
        }
    }
}

#[test]
fn a_read_only_store_from_before_the_hires_shows_no_status() {
    let store = store();
    failed(&store, "hire", CATALOG, HireStep::D, "start_failed", 1);
    store
        .with_read(|c| {
            assert!(start_statuses(c, true, &[AGENT])?.contains_key(AGENT));
            Ok(())
        })
        .unwrap();
    sql(&store, "DROP TABLE catalog_cutover_pending_local_hire");
    store
        .with_read(|c| {
            assert!(start_statuses(c, true, &[AGENT])?.is_empty());
            Ok(())
        })
        .unwrap();
}

/// Whichever agents are asked about together, each gets the answer it gets alone.
#[test]
fn the_first_kind_that_knows_an_agent_decides_for_it() {
    let store = store();
    let agents = ["deferred", "failed", "held", "unreadable", "fine"];
    for agent in agents {
        store
            .seed_board_agent_for_tests(
                agent,
                &RoomIdentity::new("opencode", agent),
                AgentRole::Head,
            )
            .unwrap();
        let reply = HireReply::failed(HireStep::D, "start_failed", Some(agent.into()));
        let reply = serde_json::to_string(&reply).unwrap();
        sql(
            &store,
            &format!(
                "INSERT INTO hire_requests(request_key,params_json,placement,project_id,agent_id,state,
                     last_completed_step,reply_json,created_at_ms,updated_at_ms)
                 VALUES('hire-{agent}','{{\"persona\":{{\"package\":\"{LOCAL}\"}}}}','hiree','{agent}','{agent}','failed','d',
                     '{reply}',1,1);
                 INSERT INTO runner_head_delivery_refusals(agent_id,consecutive_refusals,first_refused_at_ms,module_hold)
                 VALUES('{agent}',1,1,'{{\"module\":\"{agent}\"}}');"
            ),
        );
    }
    sql(
        &store,
        "INSERT INTO catalog_hire_deferred_start(request_key,agent_id,package,state,last_error)
             VALUES('hire-deferred','deferred','@example/persona','failed','runner_busy');
         UPDATE hire_requests SET reply_json='unreadable' WHERE agent_id='unreadable';
         UPDATE hire_requests SET state='started' WHERE agent_id IN ('held','fine');
         UPDATE runner_head_delivery_refusals SET module_hold=NULL WHERE agent_id='fine';",
    );
    let failed = |code: &str| CatalogHireStartStatus::StartFailed {
        failure: code.into(),
        retrying: false,
        harness: None,
    };
    let expected = BTreeMap::from([
        ("deferred".to_owned(), failed("runner_busy")),
        ("failed".to_owned(), failed("start_failed")),
        (
            "held".to_owned(),
            CatalogHireStartStatus::WaitsForModule(json!({"module":"held"})),
        ),
    ]);
    store
        .with_read(|c| {
            assert_eq!(start_statuses(c, false, &agents)?, expected);
            for agent in agents {
                assert_eq!(
                    start_statuses(c, false, &[agent])?.get(agent),
                    expected.get(agent),
                    "{agent}"
                );
            }
            Ok(())
        })
        .unwrap();
}

/// The fleet's pass reads the start status of all agents, whatever changed.
#[test]
fn more_agents_dont_add_statements_to_the_fleets_residence_read() {
    let store = store();
    let statements = || {
        store
            .with_read(|c| {
                let read = |held: Option<&[crate::fleet_status::FleetAgent]>| {
                    crate::fleet_status::fleet_status_in(
                        c,
                        store.fleet_status_cut(),
                        &Default::default(),
                        held,
                        None,
                        &store,
                    )
                    .unwrap()
                };
                let held = read(None).agents;
                let (read, statements) = counted(c, || read(Some(&held)));
                assert!(read.boards.is_none(), "only the residence is read");
                Ok(statements)
            })
            .unwrap()
    };
    let one = statements();
    // One residence read, one placement check, three hire-status reads and one of
    // stopped imports.
    // The identity cut adds its state and pair checks, but no admission query.
    assert_eq!(one, if store.fleet_status_cut() { 8 } else { 6 });
    for i in 0..30 {
        let agent = format!("fleet-{i}");
        store
            .seed_board_agent_for_tests(
                &agent,
                &RoomIdentity::new("opencode", &agent),
                AgentRole::Head,
            )
            .unwrap();
    }
    assert_eq!(statements(), one);
}

#[test]
fn app_reads_add_one_statement_for_imports_and_none_without_markers() {
    let store = store();
    store
        .with_read(|conn| {
            let many: Vec<_> = (0..30).map(|id| format!("head-{id}")).collect();
            let many: Vec<_> = many.iter().map(String::as_str).collect();
            for agents in [&[AGENT][..], many.as_slice()] {
                let (old, old_count) = counted(conn, || start_statuses(conn, false, agents));
                let (new, new_count) = counted(conn, || app_start_statuses(conn, false, agents));
                assert!(old?.is_empty() && new?.is_empty());
                assert_eq!(
                    new_count,
                    old_count + 1,
                    "one statement for all imports, none for markers that aren't there"
                );
            }
            Ok(())
        })
        .unwrap();
}

/// The fleet reads this for every live agent on every pass, so nothing in it
/// may grow with the number of finished hires, decisions or asks.
#[test]
fn the_start_status_seeks_by_agent_and_by_key() {
    let dir = ScratchDir::new("hire-start-status-plan");
    let store = crate::open_cut_migrated_for_tests(&dev_descriptor(
        "hire-start-status-plan",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    store
        .with_read(|c| {
            for (sql, seeks) in [
                (
                    deferred_starts_sql("last_error_detail", false),
                    &["d USING INDEX sqlite_autoindex_catalog_hire_deferred_start_2 (agent_id=?)"][..],
                ),
                (
                    FAILED_DIRECT_STARTS.to_owned(),
                    &["hire_requests USING INDEX idx_hire_requests_agent (agent_id=?)"][..],
                ),
                (
                    MODULE_HOLDS.to_owned(),
                    &["r USING INDEX sqlite_autoindex_runner_head_delivery_refusals_1 (agent_id=?)"][..],
                ),
                (
                    catalog_recovery_sql(),
                    &["h USING INDEX sqlite_autoindex_hire_requests_1 (request_key=?)"][..],
                ),
                (
                    crate::ask::hire_decision::approval_runner_goes_on_sql(),
                    &[
                        "d USING INDEX sqlite_autoindex_hire_decisions_1 (ask_id=?)",
                        "(edited_request_key=?)",
                    ][..],
                ),
            ] {
                let mut statement = c.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
                let values = vec!["key"; statement.parameter_count()];
                let plan = statement
                    .query_map(rusqlite::params_from_iter(values), |row| {
                        row.get::<_, String>(3)
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                assert!(
                    plan.iter().all(|step| !step.starts_with("SCAN")
                        || step == "SCAN CONSTANT ROW"
                        || step.starts_with("SCAN listed VIRTUAL TABLE")),
                    "{plan:#?}"
                );
                for seek in seeks {
                    assert!(plan.iter().any(|step| step.contains(seek)), "{seek}: {plan:#?}");
                }
            }
            Ok(())
        })
        .unwrap();
}

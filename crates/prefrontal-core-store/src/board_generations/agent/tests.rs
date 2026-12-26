use super::*;
use crate::agent_registry::{
    AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
};
use crate::board_generations::transaction;
use crate::{AlfonsoCoreStore, ScratchDir};
use prefrontal_core::work_graph::{
    store::WorkGraphStore,
    types::{CreateWorkItemInput, WorkItemType},
};

mod flow_waits;
mod retired_history;
mod writers;

fn fixture() -> AlfonsoCoreStore {
    fixture_with(crate::open_migrated_for_tests)
}

fn fixture_with(
    open: impl FnOnce(&crate::StorageDescriptor) -> Result<AlfonsoCoreStore, crate::CoreStoreError>,
) -> AlfonsoCoreStore {
    // Under a stopped clock, each change takes the next number.
    std::mem::forget(crate::InjectedClock::set(crate::now_ms()));
    let dir = ScratchDir::new("agent-board-generations");
    let store = open(&crate::dev_descriptor(
        "agent-board-generations",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap()
    .with_test_scratch(dir);
    store.ensure_local_machine_binding().unwrap();
    store
}

fn write(store: &AlfonsoCoreStore, f: impl FnOnce(&Connection) -> rusqlite::Result<()>) {
    store
        .with_conn(|conn| {
            let tx = transaction(conn)?;
            f(&tx)?;
            tx.commit()
        })
        .unwrap();
}

fn add_board(conn: &Connection, agent: &str, reference: Option<&str>) -> rusqlite::Result<()> {
    conn.execute("INSERT INTO board(agent) VALUES(?1)", [agent])?;
    conn.execute(
        "INSERT INTO board_lane(agent,id,title,status,rev,position,updated_at,last_seq)
        VALUES(?1,'lane','Next','active',1,0,1,1)",
        [agent],
    )?;
    conn.execute("INSERT INTO board_item(agent,id,lane_id,position,text,state,changed_at,wait_ref,wait_on,wait_since)
        VALUES(?1,'item','lane',0,'Next','blocked',1,?2,'waiting',1)", params![agent, reference])?;
    Ok(())
}

fn make_agent(store: &AlfonsoCoreStore, session: &str, role: AgentRole) -> String {
    let machine = store.ensure_local_machine_binding().unwrap();
    store
        .create_agent_row(&CreateAgentRow {
            name: session.into(),
            tag: "fixture".into(),
            role,
            project_id: Some(format!("project-{session}")),
            workspace_id: None,
            persona_ref: None,
            residence: AgentResidence {
                machine_id: machine.machine_id,
                harness: ResidenceHarness::OpenCode,
                address_json: serde_json::json!({"server":"server","session":session,"version":1})
                    .to_string(),
                epoch: 0,
                state: ResidenceState::Live,
            },
            created_at_ms: 1,
        })
        .unwrap()
        .agent_id
}

fn changed(store: &AlfonsoCoreStore, since: i64, agents: &[&str]) {
    let (seq, stamps) = store.board_change_snapshot().unwrap();
    assert_eq!(seq, since + 1);
    let expected = agents.iter().copied().collect::<BTreeSet<_>>();
    assert_eq!(
        stamps
            .iter()
            .filter_map(|(agent, stamp)| (*stamp > since).then_some(agent.as_str()))
            .collect::<BTreeSet<_>>(),
        expected
    );
    store.with_read(|conn| {
        let outbox = conn.prepare("SELECT object_key FROM bus_outbox WHERE family='board' AND json_extract(payload_json,'$.seq')=?1")?
            .query_map([seq], |row| row.get::<_, String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
        assert_eq!(outbox.len(), expected.len());
        assert_eq!(outbox.iter().map(String::as_str).collect::<BTreeSet<_>>(), expected);
        Ok(())
    }).unwrap();
}

fn receipt_fixture() -> AlfonsoCoreStore {
    let store = fixture();
    // The test-only queue guard writes to a temporary table. Remove its insert
    // trigger so the receipt DELETE has the same write footprint as production.
    store
        .with_conn(|conn| {
            conn.execute_batch("DROP TRIGGER temp.guard_board_generation_dirty_owner_i")
        })
        .unwrap();
    store
}

fn put_receipt(conn: &Connection, agent: &str, send: &str, at: i64) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO board_request_receipt VALUES (?1, ?2, '', ?3, '{}')",
        params![agent, send, at],
    )?;
    Ok(())
}

#[test]
fn receipt_prune_publishes_owner_generations_without_reading_board_items() {
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};

    let store = receipt_fixture();
    let [a, b, c] = ["Alpha", "Beta", "Gamma"].map(|s| make_agent(&store, s, AgentRole::Head));
    write(&store, |conn| {
        for agent in [&a, &b, &c] {
            add_board(conn, agent, None)?;
        }
        put_receipt(conn, &a, "expired", 10)?;
        put_receipt(conn, &a, "also-expired", 10)?;
        put_receipt(conn, &b, "expired", 9)?;
        put_receipt(conn, &c, "fresh", 11)
    });
    let before = store.board_change_snapshot().unwrap().0;
    let generation = |agent: &str| {
        store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT generation FROM board_owner_generation WHERE agent=?1",
                    [agent],
                    |row| row.get::<_, i64>(0),
                )
            })
            .unwrap()
    };
    let generation_c = generation(&c);
    store
        .with_conn_mut(|conn| {
            conn.flush_prepared_statement_cache();
            conn.authorizer(Some(|ctx: AuthContext<'_>| match ctx.action {
                AuthAction::Read {
                    table_name: "board_item",
                    ..
                } => Authorization::Deny,
                _ => Authorization::Allow,
            }))
        })
        .unwrap();
    let pruned = store.prune_board_receipts(10 + crate::rooms::board_owner::RECEIPT_WINDOW_MS);
    store
        .with_conn_mut(|conn| conn.authorizer(None::<fn(AuthContext<'_>) -> Authorization>))
        .unwrap();

    assert_eq!(pruned.unwrap(), 3);
    assert_eq!(generation(&a), before + 1);
    assert_eq!(generation(&b), before + 1);
    assert_eq!(generation(&c), generation_c);
    changed(&store, before, &[&a, &b]);
}

#[test]
fn receipt_delete_with_another_write_reconciles_dependencies() {
    let store = receipt_fixture();
    let owner = make_agent(&store, "Alpha", AgentRole::Head);
    write(&store, |conn| add_board(conn, &owner, None));

    for write_before_delete in [true, false] {
        let work = store
            .create_item(&CreateWorkItemInput::new(WorkItemType::Task, "target"))
            .unwrap()
            .id;
        write(&store, |conn| put_receipt(conn, &owner, "expired", 10));
        let retarget = |conn: &Connection| {
            conn.execute(
                "UPDATE board_item SET wait_ref=?1 WHERE agent=?2",
                params![format!("work:{work}"), owner],
            )
        };
        store
            .with_conn(|conn| {
                let mut tx = transaction(conn)?;
                if write_before_delete {
                    assert_eq!(retarget(&tx)?, 1);
                }
                assert_eq!(tx.delete_expired_receipts(10, 512)?, 1);
                if !write_before_delete {
                    assert_eq!(retarget(&tx)?, 1);
                }
                tx.commit()
            })
            .unwrap();
        let dependencies = store
            .with_read(|conn| {
                conn.prepare(
                    "SELECT object_key FROM board_dependency WHERE owner=?1 AND kind='work'",
                )?
                .query_map([&owner], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()
            })
            .unwrap();
        assert_eq!(dependencies, [work]);
    }
}

#[test]
fn binding_an_ask_head_publishes_the_native_board_change_before_any_read() {
    use prefrontal_core::ask::store::AskStore;
    let store = fixture();
    let agent = make_agent(&store, "Head", AgentRole::Head);
    let ask = serde_json::from_value(serde_json::json!({
        "requestID":"unattributed-ask", "recipientKind":"user", "askerSessionID":"Head",
        "question":"Proceed?", "askedAt":10
    }))
    .unwrap();
    store.record(&ask).unwrap();
    let before = store.board_change_snapshot().unwrap().0;
    assert!(store
        .bind_ask_head_agent("unattributed-ask", &agent)
        .unwrap());
    changed(&store, before, &[&agent]);
    assert!(!store
        .bind_ask_head_agent("unattributed-ask", &agent)
        .unwrap());
    assert_eq!(store.board_change_snapshot().unwrap().0, before + 1);
}

#[test]
fn retarget_propagates_through_two_and_three_agent_waits_without_a_read() {
    let store = fixture();
    let ids = ["Alpha", "Beta", "Gamma"].map(|s| make_agent(&store, s, AgentRole::Head));
    let [a, b, c] = ids.each_ref().map(String::as_str);
    let work = store
        .create_item(&CreateWorkItemInput::new(WorkItemType::Task, "external"))
        .unwrap()
        .id;
    write(&store, |tx| {
        tx.execute("INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at) VALUES('wex_due',?1,'bg_due',1)", [&work])?;
        tx.execute(
            "INSERT INTO owned_execution_deadline VALUES('task','bg_due',4000)",
            [],
        )?;
        add_board(tx, a, Some(&format!("item:{b}/item")))?;
        add_board(tx, b, Some(&format!("item:{c}/item")))?;
        add_board(tx, c, None)
    });
    write(&store, |tx| {
        tx.execute(
            "UPDATE board_item SET wait_ref=?1 WHERE agent=?2",
            params![format!("work:{work}"), c],
        )?;
        Ok(())
    });
    let since = store.board_change_snapshot().unwrap().0;
    write(&store, |tx| {
        tx.execute("UPDATE owned_execution_deadline SET due_at_ms=5000 WHERE kind='task' AND execution_id='bg_due'", [])?;
        Ok(())
    });
    changed(&store, since, &[a, b, c]);
}

#[test]
fn commit_guard_rejects_each_undrained_queue_and_allows_savepoint_rollback() {
    let store = fixture();
    for sql in [
        "INSERT INTO board_change_pending VALUES('probe')",
        "INSERT INTO board_generation_pending VALUES('probe','probe')",
        "INSERT INTO board_generation_dirty_owner VALUES('probe')",
    ] {
        assert!(
            store.with_conn(|conn| conn.execute(sql, [])).is_err(),
            "{sql}"
        );
        store
            .with_conn(|conn| {
                let tx = conn.unchecked_transaction()?;
                tx.execute_batch("SAVEPOINT trial")?;
                tx.execute(sql, [])?;
                tx.execute_batch("ROLLBACK TO trial; RELEASE trial")?;
                tx.commit()
            })
            .unwrap();
    }
}

#[test]
fn answered_and_dismissed_asks_signal_waiters_before_any_board_read() {
    let store = fixture();
    let owner = make_agent(&store, "Waiter", AgentRole::Head);
    let mut since = store.board_change_snapshot().unwrap().0;
    for (id, answer) in [("ask_answer", true), ("ask_dismiss", false)] {
        write(&store, |tx| {
            tx.execute("INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,question,asked_at) VALUES(?1,'user','other-session','Continue?',10)", [id])?;
            let reference = format!("ask:{id}");
            if answer {
                add_board(tx, &owner, Some(&reference))?;
            } else {
                tx.execute(
                    "UPDATE board_item SET wait_ref=?1 WHERE agent=?2",
                    params![reference, owner],
                )?;
            }
            Ok(())
        });
        // The ask is from another session, so only the wait can subscribe this board.
        // No board read or subscription repair separates the wait write and resolution.
        since += 1;
        if answer {
            assert!(matches!(
                store.persist_answer_by(id, "yes", 20, None).unwrap(),
                prefrontal_core::ask::types::PersistAnswerResult::Ok {
                    already_answered: false,
                    ..
                }
            ));
        } else {
            assert!(matches!(
                store
                    .resolve_user_ask_by(id, "other-session", false, None, 20)
                    .unwrap(),
                prefrontal_core::ask::types::ResolveUserAskResult::Ok(_)
            ));
        }
        changed(&store, since, &[&owner]);
        since += 1;
    }
}

#[test]
fn cycle_and_fanout_bump_every_owner_once() {
    let store = fixture();
    let a = make_agent(&store, "Alpha", AgentRole::Head);
    let b = make_agent(&store, "Beta", AgentRole::Head);
    let waiters = (0..12)
        .map(|i| make_agent(&store, &format!("Waiter {i}"), AgentRole::Head))
        .collect::<Vec<_>>();
    write(&store, |tx| {
        add_board(tx, &a, Some(&format!("item:{b}/item")))?;
        add_board(tx, &b, Some(&format!("item:{a}/item")))?;
        for waiter in &waiters {
            add_board(tx, waiter, Some(&format!("item:{a}/item")))?;
        }
        tx.execute_batch("CREATE TABLE test_generation_bumps(agent TEXT); CREATE TRIGGER test_generation_bumped AFTER UPDATE ON board_owner_generation BEGIN INSERT INTO test_generation_bumps VALUES(NEW.agent); END;")
    });
    let since = store.board_change_snapshot().unwrap().0;
    write(&store, |tx| {
        tx.execute(
            "UPDATE board_item SET changed_at=changed_at+1 WHERE agent IN (?1,?2)",
            params![a, b],
        )?;
        Ok(())
    });
    let mut expected = vec![a.as_str(), b.as_str()];
    expected.extend(waiters.iter().map(String::as_str));
    changed(&store, since, &expected);
    store
        .with_read(|conn| {
            let bumps = conn
                .prepare("SELECT agent,count(*) FROM test_generation_bumps GROUP BY agent")?
                .query_map([], |r| {
                    Ok((r.get::<_, String>(0)?, crate::sql_int::get::<usize>(r, 1)?))
                })?
                .collect::<rusqlite::Result<std::collections::BTreeMap<_, _>>>()?;
            // Each owner was bumped once when its board was seeded and once when
            // both cycle items changed in the same transaction.
            assert_eq!(
                bumps,
                expected
                    .iter()
                    .map(|agent| (agent.to_string(), 2))
                    .collect()
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn unrelated_work_and_seen_cursor_do_not_repeat_a_board_notification() {
    let store = fixture();
    let owner = make_agent(&store, "Owner", AgentRole::Head);
    let since = store.board_change_snapshot().unwrap().0;
    write(&store, |tx| add_board(tx, &owner, None));
    for _ in 0..100 {
        store
            .create_item(&CreateWorkItemInput::new(WorkItemType::Task, "not related"))
            .unwrap();
    }
    write(&store, |tx| {
        tx.execute("INSERT INTO board_seen VALUES(?1,1)", [&owner])?;
        Ok(())
    });
    changed(&store, since, &[&owner]);
}

#[test]
fn repairs_a_missing_generation_without_legacy_rooms() {
    let store = fixture();
    let owner = make_agent(&store, "Head", AgentRole::Head);
    let before = store
        .with_read(|conn| agent_validator(conn, &owner))
        .unwrap()
        .unwrap();
    write(&store, |tx| {
        tx.execute(
            "DELETE FROM board_owner_generation WHERE agent=?1",
            [&owner],
        )?;
        assert!(rebuild_if_inconsistent(tx)?);
        Ok(())
    });
    let after = store
        .with_read(|conn| agent_validator(conn, &owner))
        .unwrap()
        .unwrap();
    assert_ne!(before.split(':').next(), after.split(':').next());
    assert!(!store.with_read(rebuild_if_inconsistent).unwrap());
    let now = store.board_change_snapshot().unwrap().0;
    write(&store, |tx| add_board(tx, &owner, None));
    changed(&store, now, &[&owner]);
}

use super::*;
use crate::runner_head::RunnerHeadBinding;
use serde_json::json;

fn store() -> AlfonsoCoreStore {
    let scratch = crate::ScratchDir::new("entorhinal-residence");
    crate::open_migrated_for_tests(&crate::dev_descriptor(
        "residence",
        scratch.join("store.db").to_string_lossy(),
    ))
    .unwrap()
    .with_test_scratch(scratch)
}

fn claim(status: &str, epoch: i64) -> EntorhinalResidence {
    EntorhinalResidence {
        agent_id: "agent_head".into(),
        status: status.into(),
        holder: Some("other".into()),
        holder_box: None,
        holder_name: Some("Other computer".into()),
        epoch,
        observed_at_ms: 7,
    }
}

#[test]
fn this_computers_name_comes_from_an_agent_it_holds() {
    let store = store();
    assert_eq!(store.local_computer_name().unwrap(), None);
    let record = |agent: &str, status: &str, name: &str| {
        store
            .record_entorhinal_residence(&EntorhinalResidence {
                agent_id: agent.into(),
                holder_name: Some(name.into()),
                ..claim(status, 1)
            })
            .unwrap();
    };
    record("agent_away", "held_elsewhere", "Other computer");
    record("agent_unnamed", "held_here", "This machine");
    assert_eq!(store.local_computer_name().unwrap(), None);
    record("agent_here", "held_here", "Studio");
    assert_eq!(
        store.local_computer_name().unwrap().as_deref(),
        Some("Studio")
    );
}

#[test]
fn residence_batch_preserves_epoch_status_and_move_gate_rules() {
    let store = store();
    let initial = claim("held_elsewhere", 2);
    assert!(store.record_entorhinal_residence(&initial).unwrap());
    let moving = EntorhinalResidence {
        agent_id: "agent_moving".into(),
        ..claim("held_here", 1)
    };
    let fresh = EntorhinalResidence {
        agent_id: "agent_fresh".into(),
        ..claim("held_here", 1)
    };
    store
        .with_conn(|conn| {
            conn.execute_batch(
                "INSERT INTO catalog_use_state(agent_id,after_residence) VALUES
         ('agent_head',1),('agent_moving',1),('agent_fresh',1);",
            )
        })
        .unwrap();

    assert_eq!(
        store
            .record_entorhinal_residence_batch(
                [
                    (&claim("future_status", 3), Some(false), None, false),
                    (&moving, Some(true), None, false),
                    (&claim("held_here", 1), Some(false), None, false),
                    (&fresh, Some(false), None, false),
                ]
                .into_iter()
            )
            .unwrap(),
        [false, true, false, true]
    );
    assert_eq!(
        store.entorhinal_residence("agent_head").unwrap(),
        Some(initial)
    );
    assert_eq!(
        store.entorhinal_residence("agent_moving").unwrap(),
        Some(moving)
    );
    assert_eq!(
        store.entorhinal_residence("agent_fresh").unwrap(),
        Some(fresh)
    );
    store
        .with_read(|conn| {
            let gates = conn
                .prepare(
                    "SELECT after_residence,moving FROM catalog_use_state
            JOIN entorhinal_residence USING(agent_id) ORDER BY agent_id",
                )?
                .query_map([], |row| {
                    Ok((row.get::<_, bool>(0)?, row.get::<_, Option<bool>>(1)?))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert_eq!(
                gates,
                [(false, Some(false)), (true, None), (true, Some(true))]
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn entorhinal_epochs_never_compare_to_local_residence_and_unknown_never_releases() {
    let store = store();
    store
        .register_inbox_test_head("agent_head", "opencode", "session")
        .unwrap();
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "UPDATE agent SET residence_epoch=430 WHERE agent_id='agent_head'",
                [],
            )
            .map(|_| ())
        })
        .unwrap();
    assert!(store
        .record_entorhinal_residence(&claim("held_elsewhere", 1))
        .unwrap());
    assert!(store.entorhinal_held_elsewhere("agent_head").unwrap());
    assert!(!store
        .record_entorhinal_residence(&claim("future_status", 10))
        .unwrap());
    assert_eq!(
        store.entorhinal_residence("agent_head").unwrap(),
        Some(claim("held_elsewhere", 1))
    );
    assert!(store
        .record_entorhinal_residence(&claim("held_here", 2))
        .unwrap());
    assert!(!store.entorhinal_held_elsewhere("agent_head").unwrap());
    assert!(!store
        .record_entorhinal_residence(&claim("held_elsewhere", 1))
        .unwrap());
    assert_eq!(
        store.entorhinal_residence("agent_head").unwrap(),
        Some(claim("held_here", 2))
    );
    let epoch: i64 = store
        .with_read(|c| {
            c.query_row(
                "SELECT residence_epoch FROM agent WHERE agent_id='agent_head'",
                [],
                |r| r.get(0),
            )
        })
        .unwrap();
    assert_eq!(epoch, 430);
}

#[test]
fn entorhinal_foreign_claim_excludes_refresh_subscription_and_inbox_residence_until_released() {
    let store = store();
    store
        .register_inbox_test_head("agent_head", "opencode", "session")
        .unwrap();
    let binding = RunnerHeadBinding {
        agent_id: "agent_head".into(),
        runner_module: "thalamus-harness".into(),
        harness: "opencode".into(),
        native_session: "session".into(),
        project_root: "/work/project".into(),
        model: json!({"provider":"anthropic","model":"claude"}),
        plan: json!({"identity":"plan-a"}),
        plan_identity: "plan-a".into(),
        host_started_at_ms: None,
        adopted_at_ms: None,
    };
    store.record_runner_head_plan(&binding, 1).unwrap();
    store
        .mark_runner_head_adopted("agent_head", "plan-a", 2)
        .unwrap();
    let target = crate::inbox::InboxTarget::Head("agent_head".into());
    assert!(store.inbox_target_residence(&target).unwrap().is_some());
    assert_eq!(store.live_runner_head_bindings().unwrap().len(), 1);
    assert_eq!(
        store
            .live_runner_head_subscription_bindings()
            .unwrap()
            .len(),
        1
    );
    store
        .record_entorhinal_residence(&claim("held_elsewhere", 1))
        .unwrap();
    assert!(store.inbox_target_residence(&target).unwrap().is_none());
    assert!(store.live_runner_head_bindings().unwrap().is_empty());
    assert!(store
        .live_runner_head_subscription_bindings()
        .unwrap()
        .is_empty());
    assert!(store
        .entorhinal_session_away("opencode", "session")
        .unwrap());
    store
        .record_entorhinal_residence(&claim("held_here", 2))
        .unwrap();
    assert!(store.inbox_target_residence(&target).unwrap().is_some());
    assert_eq!(store.live_runner_head_bindings().unwrap().len(), 1);
    assert_eq!(
        store
            .live_runner_head_subscription_bindings()
            .unwrap()
            .len(),
        1
    );
    assert!(!store
        .entorhinal_session_away("opencode", "session")
        .unwrap());
    assert!(store.entorhinal_residence("missing").unwrap().is_none());
    assert!(!store.entorhinal_held_elsewhere("missing").unwrap());
}

#[test]
fn entorhinal_unclaimed_and_initial_unknown_do_not_hold() {
    let store = store();
    store
        .record_entorhinal_residence(&claim("future_status", 0))
        .unwrap();
    assert_eq!(
        store
            .entorhinal_residence("agent_head")
            .unwrap()
            .unwrap()
            .status,
        "unknown"
    );
    assert!(!store.entorhinal_held_elsewhere("agent_head").unwrap());
    store
        .record_entorhinal_residence(&claim("unclaimed", 0))
        .unwrap();
    assert!(!store.entorhinal_held_elsewhere("agent_head").unwrap());
    store
        .record_entorhinal_residence(&claim("held_elsewhere", 1))
        .unwrap();
    assert!(!store
        .record_entorhinal_residence(&claim("unclaimed", 0))
        .unwrap());
    assert!(store.entorhinal_held_elsewhere("agent_head").unwrap());
}

/// A hired head whose residence was archived is retired on this computer like
/// a project head, so its old session is ended instead of left live.
#[test]
fn an_archived_hired_head_is_retired_locally() {
    let store = store();
    store
        .register_inbox_test_head("agent_head", "opencode", "session")
        .unwrap();
    store.adopt_daemon_machine_id(&"a".repeat(32), 1).unwrap();
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "UPDATE agent SET role='hiree' WHERE agent_id='agent_head'",
                [],
            )
        })
        .unwrap();
    assert!(store
        .record_entorhinal_residence(&EntorhinalResidence {
            holder: None,
            holder_name: None,
            ..claim("archived", 1)
        })
        .unwrap());
    let retirements = store.archived_head_retirements().unwrap();
    assert_eq!(
        retirements.len(),
        1,
        "the archived hired head is not retired"
    );
    assert_eq!(retirements[0].agent_id, "agent_head");
}

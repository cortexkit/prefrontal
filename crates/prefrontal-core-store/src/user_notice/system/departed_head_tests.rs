use super::tests::{content, store};
use super::*;
use crate::agent_move::{MovePrepareCheckpoint, MoveRelease, MoveReleaseTarget, PrepareSource};
use crate::runner_head::RunnerHeadBinding;
use serde_json::json;
use sha2::{Digest, Sha256};

const MINUTE: i64 = 60_000;
const DAY: i64 = 86_400_000;

fn bind(store: &AlfonsoCoreStore, head: &str) -> RunnerHeadBinding {
    let session = format!("session-{head}");
    store
        .register_inbox_test_head(head, "broca", &session)
        .unwrap();
    binding(store, head, "broca", &session)
}

fn binding(
    store: &AlfonsoCoreStore,
    head: &str,
    harness: &str,
    session: &str,
) -> RunnerHeadBinding {
    store.with_conn(|c| {
        c.execute(
            "INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,
             project_root,model_json,plan_json,plan_identity,adopted_at_ms,created_at_ms,updated_at_ms)
             VALUES(?1,'thalamus',?2,?3,'/fixture','{}','{}','fixture',0,0,0)",
            params![head, harness, session],
        )
    }).unwrap();
    store.runner_head_binding(head).unwrap().unwrap()
}

fn turn_failure_alert(store: &AlfonsoCoreStore, binding: &RunnerHeadBinding) -> String {
    let alert = content("attention");
    for (run, at) in [
        ("run-1", MINUTE),
        ("run-2", 2 * MINUTE),
        ("run-3", 3 * MINUTE),
    ] {
        store
            .observe_runner_head_turn_end(
                binding,
                run,
                Some(("model_error", "fixture")),
                at,
                &alert,
                "fixture",
            )
            .unwrap();
    }
    let key = format!("head-turn-failures:{}", binding.agent_id);
    assert_eq!(notice(store, &key).unwrap().resolved_at, None);
    key
}

fn delivery_refusal_alert(store: &AlfonsoCoreStore, head: &str) -> String {
    let alert = content("attention");
    for at in [0, 6 * MINUTE] {
        store
            .with_conn(|c| {
                head_delivery_refusals::refused(
                    c,
                    head,
                    "runner_refused",
                    "fixture",
                    head_delivery_refusals::RefusalScope::Agent,
                    at,
                    &alert,
                )
            })
            .unwrap();
    }
    let key = format!("head-delivery-refusals:{head}");
    assert_eq!(notice(store, &key).unwrap().resolved_at, None);
    key
}

fn retire(store: &AlfonsoCoreStore, head: &str, at: i64) {
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "UPDATE agent SET terminal_reason='deleted',terminal_at_ms=?2 WHERE agent_id=?1",
                params![head, at],
            )?;
            Ok(())
        })
        .unwrap();
    store
        .with_conn(|c| {
            let tx = c.unchecked_transaction()?;
            crate::inbox::retire_agent_tx(&tx, head, at, at)?;
            tx.commit()
        })
        .unwrap();
}

fn notice(store: &AlfonsoCoreStore, key: &str) -> Option<UserNotice> {
    store
        .get_user_notice_by_key("system", "system", key)
        .unwrap()
}

#[test]
fn fleet_last_turn_failure_tracks_the_streak_of_the_current_local_chat() {
    use crate::entorhinal_residence::EntorhinalResidence;
    use crate::{FleetGroup, FleetLastTurnFailure};
    use std::collections::BTreeSet;

    let (_scratch, store) = store("fleet-last-turn-failure");
    let binding = bind(&store, "head-a");
    store
        .replace_agent_placement(
            &serde_json::from_value(json!({
                "watermark":"1", "last_success_ms":1, "lag_ms":0,
                "projects":[{"project_id":"project-head-a", "workspace_id":null, "roots":["/fixture"]}]
            }))
            .unwrap(),
        )
        .unwrap();
    let groups = BTreeSet::from([FleetGroup::LastTurnFailure]);
    let read = || {
        store
            .read_fleet_status(&groups, None)
            .unwrap()
            .last_turn_failures
            .unwrap()
            .remove(&binding.agent_id)
    };
    let alert = content("attention");
    let end = |run, at, failure| {
        store
            .observe_runner_head_turn_end(&binding, run, failure, at, &alert, "fixture")
            .unwrap();
    };
    let withdraw = |run| {
        store
            .withdraw_runner_head_turn_failure(&binding, run, 5, &alert, "fixture")
            .unwrap();
    };

    assert_eq!(read(), None);
    end("first", 1, Some(("first_code", "first message")));
    let first = FleetLastTurnFailure {
        at_ms: 1,
        code: "first_code".into(),
        message: "first message".into(),
        in_a_row: 1,
    };
    assert_eq!(read().as_ref(), Some(&first));
    end("second", 2, Some(("second_code", "second message")));
    assert_eq!(
        read(),
        Some(FleetLastTurnFailure {
            at_ms: 2,
            code: "second_code".into(),
            message: "second message".into(),
            in_a_row: 2,
        })
    );
    withdraw("second");
    assert_eq!(read().as_ref(), Some(&first));
    end("good", 6, None);
    assert_eq!(read(), None);

    end("latest", 7, Some(("first_code", "first message")));
    let local_failure = read().unwrap();
    for (epoch, status, holder) in [
        (1, "held_elsewhere", Some("other-computer")),
        (2, "archived", None),
        (3, "held_here", Some("local-computer")),
    ] {
        store
            .record_entorhinal_residence(&EntorhinalResidence {
                agent_id: binding.agent_id.clone(),
                status: status.into(),
                holder: holder.map(str::to_owned),
                holder_box: None,
                holder_name: None,
                epoch,
                observed_at_ms: 7 + epoch,
            })
            .unwrap();
        assert_eq!(
            read().as_ref(),
            (status == "held_here").then_some(&local_failure),
            "{status}"
        );
    }
    store
        .register_inbox_test_head(&binding.agent_id, "broca", "replacement")
        .unwrap();
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE runner_head_binding SET native_session='replacement' WHERE agent_id=?1",
                [&binding.agent_id],
            )
        })
        .unwrap();
    assert_eq!(read(), None);
}

#[test]
fn successful_head_turn_writes_the_failure_notice_only_when_resolving_it() {
    let (_scratch, store) = store("turn-failure-recovery");
    let binding = bind(&store, "head-a");
    let key = SystemNoticePrefix::HeadTurnFailures.key(&binding.agent_id);
    let success = |run, now| {
        let changes = || store.with_conn(|c| Ok(c.total_changes())).unwrap();
        let before = changes();
        store
            .observe_runner_head_turn_end(
                &binding,
                run,
                None,
                now,
                &content("attention"),
                "Answers again.",
            )
            .unwrap();
        // The streak and replay window account for one row change on every turn.
        changes() - before - 1
    };

    assert_eq!(success("first-success", 0), 0);
    assert!(notice(&store, &key).is_none());

    assert_eq!(turn_failure_alert(&store, &binding), key);
    assert_eq!(success("recovered", 4 * MINUTE), 1);
    let resolved = notice(&store, &key).unwrap();
    assert_eq!(resolved.resolved_at, Some(4 * MINUTE));
    assert_eq!(resolved.resolution.as_deref(), Some("Answers again."));

    assert_eq!(success("next-success", 5 * MINUTE), 0);
}

#[test]
fn successful_head_turn_preserves_a_withdrawn_failure_notice_resolution() {
    let (_scratch, store) = store("turn-failure-withdrawn");
    let binding = bind(&store, "head-a");
    let key = turn_failure_alert(&store, &binding);
    let alert = content("attention");
    store
        .withdraw_runner_head_turn_failure(&binding, "run-3", 4 * MINUTE, &alert, "Was waiting.")
        .unwrap();

    store
        .observe_runner_head_turn_end(
            &binding,
            "recovered",
            None,
            5 * MINUTE,
            &alert,
            "Answers again.",
        )
        .unwrap();

    let withdrawn = notice(&store, &key).unwrap();
    assert_eq!(withdrawn.resolved_at, Some(4 * MINUTE));
    assert_eq!(withdrawn.resolution.as_deref(), Some("Was waiting."));
}

fn assert_no_streaks(store: &AlfonsoCoreStore, head: &str) {
    let counts = store
        .with_read(|c| {
            c.query_row(
                "SELECT (SELECT count(*) FROM runner_head_turn_failures WHERE agent_id=?1),
                    (SELECT count(*) FROM runner_head_delivery_refusals WHERE agent_id=?1)",
                [head],
                |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?)),
            )
        })
        .unwrap();
    assert_eq!(counts, (0, 0));
}

fn assert_eventually_pruned(store: &AlfonsoCoreStore, key: &str, retired_at: i64) {
    for days in [8, 31, 62, 93] {
        store.expire_user_notices(retired_at + days * DAY).unwrap();
        store
            .delete_expired_user_notices(retired_at + days * DAY)
            .unwrap();
    }
    assert!(
        notice(store, key).is_none(),
        "retention did not delete {key}"
    );
}

#[test]
fn retiring_a_head_resolves_its_turn_failure_alert_for_retention() {
    let (_scratch, store) = store("turn-failure-retired");
    let binding = bind(&store, "head-a");
    let key = turn_failure_alert(&store, &binding);

    let at = 4 * MINUTE;
    retire(&store, "head-a", at);
    // A success arriving from the retired binding cannot take credit for recovery.
    store
        .observe_runner_head_turn_end(
            &binding,
            "run-4",
            None,
            5 * MINUTE,
            &content("attention"),
            "fixture",
        )
        .unwrap();
    assert_eq!(notice(&store, &key).unwrap().resolved_at, Some(at));
    assert_no_streaks(&store, "head-a");
    assert_eventually_pruned(&store, &key, at);
}

#[test]
fn retiring_a_head_resolves_its_delivery_refusal_alert_for_retention() {
    let (_scratch, store) = store("delivery-refusal-retired");
    bind(&store, "head-b");
    let key = delivery_refusal_alert(&store, "head-b");

    let at = 7 * MINUTE;
    retire(&store, "head-b", at);
    assert_eq!(notice(&store, &key).unwrap().resolved_at, Some(at));
    assert_no_streaks(&store, "head-b");
    assert_eventually_pruned(&store, &key, at);
}

#[test]
fn release_to_another_holder_resolves_both_head_alerts() {
    let scratch = crate::ScratchDir::new("head-alerts-on-release");
    crate::enable_test_ambient_root();
    let store = crate::open_cut_migrated_for_tests(&crate::dev_descriptor(
        "head-alerts-on-release",
        scratch.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    let agent = "head-a";
    store.with_board_write_for_test(|c| c.execute_batch(
        "INSERT INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES('local-machine','local','local');
         INSERT INTO agent_identity_replica_agent(agent_id,name,name_version,name_normalization_version,tag,labels_json,role,project_id,created_at_ms,updated_at_ms,generation,row_json)
         VALUES('head-a','Head',1,1,'head','[]','head','project-head',1,1,1,'{}');
         INSERT INTO agent_residence(agent_id,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,updated_at_ms)
         VALUES('head-a','local-machine','pi','{\"connection_epoch\":1,\"generation\":7,\"project_root\":\"/fixture\",\"registration_id\":\"fixture-registration\",\"route\":\"pi_plugin\",\"session\":\"session-a\",\"v\":1}',1,'live',1);
         INSERT INTO entorhinal_residence(agent_id,status,epoch,observed_at_ms) VALUES('head-a','held_here',1,1);"
    )).unwrap();
    let binding = binding(&store, agent, "pi", "session-a");
    let turn = turn_failure_alert(&store, &binding);
    let refusal = delivery_refusal_alert(&store, agent);

    let cut = "move-cut";
    let request = json!({});
    let reply = json!({});
    let PrepareSource::Frozen(header) = store
        .begin_agent_move(agent, cut, &json!({}), &request, 7 * MINUTE)
        .unwrap()
    else {
        panic!("expected a local head to be frozen for the move");
    };
    let members: Vec<_> = store
        .agent_move_snapshot(&header)
        .unwrap()
        .unwrap()
        .records
        .into_iter()
        .map(|record| {
            (
                record.table,
                record.key,
                format!("{:x}", Sha256::digest(&record.json)),
            )
        })
        .collect();
    assert!(store
        .save_move_prepare_checkpoint(
            &header,
            &MovePrepareCheckpoint {
                spool_name: None,
                len: 0,
                digest: None,
                reply: reply.clone(),
            },
            &members
        )
        .unwrap());
    assert!(store
        .finish_move_prepare(&header, &request)
        .unwrap()
        .is_some());
    assert!(store
        .finish_move_export(cut, &request, &reply, "prefrontal", 7 * MINUTE)
        .unwrap());
    for key in [&turn, &refusal] {
        assert_eq!(notice(&store, key).unwrap().resolved_at, None);
    }

    let at = 8 * MINUTE;
    assert!(matches!(
        store
            .release_agent_move(
                cut,
                MoveReleaseTarget::Holder(Some("00000000000000000000000000000002")),
                &request,
                &reply,
                at,
            )
            .unwrap(),
        MoveRelease::Committed(_)
    ));
    for key in [turn, refusal] {
        assert_eq!(notice(&store, &key).unwrap().resolved_at, Some(at));
    }
    assert_no_streaks(&store, agent);
}

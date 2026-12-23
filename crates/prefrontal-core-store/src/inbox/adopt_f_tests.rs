use super::*;
use crate::{dev_descriptor, open_migrated_for_tests, ScratchDir};
use std::sync::{Arc, Mutex};

#[derive(Clone, Default)]
struct Logs(Arc<Mutex<Vec<(tracing::Level, String)>>>);

impl tracing::Subscriber for Logs {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        struct Fields(String);
        impl tracing::field::Visit for Fields {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                self.0.push_str(&format!("{}={value:?} ", field.name()));
            }
        }
        let mut fields = Fields(String::new());
        event.record(&mut fields);
        self.0
            .lock()
            .unwrap()
            .push((*event.metadata().level(), fields.0));
    }
}

struct Fixture {
    _dir: ScratchDir,
    store: AlfonsoCoreStore,
    key: String,
}

impl Fixture {
    fn new(name: &str) -> Self {
        let dir = ScratchDir::new(name);
        let store = open_migrated_for_tests(&dev_descriptor(
            name,
            dir.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        store
            .register_inbox_test_head("head", "opencode", "session")
            .unwrap();
        let key = format!("host-crash-{name}-run-sid");
        let hold = json!({"runId":"run-sid", "runStartedAt":100, "noticeId":key,
            "noticeKind":"host_crash", "message":"The worker is parked.", "evidence":"host reboot"});
        store.with_conn(|c| {
            c.execute("INSERT INTO manager_task(background_task_id,parent_session_id,parent_directory,description,substrate,task_state,status_snapshot,recovery_state,session_id,started_at,row_version,time_created,time_updated,progress_json)
                VALUES('worker','session','/test','test','broca','detached_running','running','detached','worker-session',100,1,1,1,?1)", [json!({"hostCrashHold":hold}).to_string()])?;
            Ok(())
        }).unwrap();
        Self {
            _dir: dir,
            store,
            key,
        }
    }

    fn payload(body: &str) -> Value {
        json!({"broca_notice":"host_crash", "worker_run":100,
            "parts":[{"type":"text", "text":format!("<system-reminder>\n{body}\n</system-reminder>")}]})
    }

    fn item(&self) -> InboxItem {
        self.store
            .inbox_core_item_by_key(
                "broca_worker_notice",
                &format!("broca_worker_notice:{}:run:100", self.key),
            )
            .unwrap()
            .unwrap()
    }

    fn post(&self, payload: &Value, now: i64) -> CoreNoticeOutcome {
        self.store
            .inbox_group_f_notice(
                "broca_worker_notice",
                &self.key,
                Some("worker"),
                "session",
                payload,
                now,
            )
            .unwrap()
    }

    fn effect(&self, body: &str) {
        self.store.with_conn(|c| {
            c.execute("INSERT INTO effect_intent(effect_id,task_id,effect_type,target_session,owner_provider,intent_epoch,transport,payload_json,status,created_at,next_reconcile_at)
                VALUES(?1,'worker','notify_parent','session','provider',1,'live_server',?2,'not_sent',500,600)", params![self.key,Self::payload(body).to_string()])?;
            Ok(())
        }).unwrap();
    }

    fn changes(&self) -> u64 {
        self.store.with_conn(|c| Ok(c.total_changes())).unwrap()
    }
}

#[test]
fn deferred_slice_refusal_is_obsolete_after_it_launches() {
    use prefrontal_core::work_graph::store::WorkGraphStore;

    let f = Fixture::new("spec-launch-refusal-currentness");
    f.store.with_conn(|c| {
        c.execute_batch(
            "INSERT INTO consult(consult_id,consult_kind,caller_kind,caller_session,caller_directory,
                prompt_json,resolved_scope_json,phase,created_at,updated_at,
                caller_origin_dir,caller_project_id,caller_project_id_provisional)
                 VALUES('ct_spec','spec','primary','session','/test','{}','{}','dispatch',1,1,
                    '/test','fixture-project',0);
             INSERT INTO campaign(campaign_id,phase,spec_rounds_used,created_at,updated_at)
                 VALUES('ct_spec','dispatch',1,1,1);
             INSERT INTO work_items(id,type,title,status,campaign_id,campaign_revision,campaign_role,created_at,updated_at)
                 VALUES('wi:ct_spec:1:s1','task','Slice','in_progress','ct_spec',1,'s1',1,1);
             INSERT INTO work_dispatch_intent(intent_id,item_id,campaign_id,bg_task_id,
                campaign_revision,launch_payload_json,launch_payload_hash,state,created_at)
                 VALUES('intent','wi:ct_spec:1:s1','ct_spec','bg_slice',1,'{}','hash','pending',1);",
        )
    }).unwrap();
    let family = "spec_caller_notice";
    let key = "notify-dispatch-refusal-intent-c_level_no_coding_workers";
    let code = "c_level_no_coding_workers";
    f.store
        .record_dispatch_launch_refusal("intent", code)
        .unwrap();
    let payload = json!({
        "campaign_id": "ct_spec", "status": "dispatch_blocked", "publication_status": "dispatch_blocked",
        "dispatch_refusal_code": code, "dispatch_intent_id": "intent",
        "slice_id": "wi:ct_spec:1:s1", "work_item_id": "wi:ct_spec:1:s1", "repository_path": "/test",
        "parts": [{"type": "text", "text": "Spec slice is blocked because no coding workers are available."}],
    });
    let outcome = f
        .store
        .inbox_group_f_notice(family, key, None, "session", &payload, 2)
        .unwrap();
    let CoreNoticeOutcome::Inserted { item_id, .. } = outcome else {
        panic!("the refusal notice was not filed: {outcome:?}");
    };
    let is_current = || {
        f.store
            .with_read(|c| current(c, &load_item(c, &item_id)?.unwrap()))
            .unwrap()
    };
    assert!(
        is_current(),
        "the notice describes an intent still waiting to launch"
    );

    f.store.clear_dispatch_launch_refusal("intent").unwrap();
    assert!(!is_current(), "the notice's refusal has been cleared");
    f.store
        .record_dispatch_launch_refusal("intent", code)
        .unwrap();
    assert!(is_current(), "the same refusal is holding the intent again");
    f.store.mark_dispatch_launched("intent").unwrap();
    assert!(
        !is_current(),
        "the notice must not report a slice that launched as blocked"
    );
}

#[test]
fn worktree_include_copy_notice_rides_and_deduplicates_by_launch() {
    let f = Fixture::new("worktree-include-copy-failure");
    let family = "worktree_include_copy_notice";
    let post = |text, now| {
        f.store
            .inbox_group_f_notice(
                family,
                "worker",
                None,
                "session",
                &json!({"parts":[{"type":"text","text":text}]}),
                now,
            )
            .unwrap()
    };
    let first = post(".env was not copied", 1_000);
    let CoreNoticeOutcome::Inserted { ref item_id, .. } = first else {
        panic!("first notice was not inserted: {first:?}");
    };
    let read = || {
        f.store
            .inbox_core_item_by_key(family, "worktree_include_copy_notice:worker")
            .unwrap()
            .unwrap()
    };
    let original = read();
    assert_eq!(original.notice.attention, Attention::Ride);
    assert!(original.passes_dnd());
    f.store
        .with_conn(|c| {
            c.execute("DELETE FROM inbox_receipt WHERE item_id=?1", [item_id])?;
            c.execute(
                "UPDATE manager_task SET started_at=1500 WHERE background_task_id='worker'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(post("another failure on redrive", 2_000), first);
    assert_eq!(read(), original);
}

#[test]
fn worktree_retention_redrive_keeps_the_original_notice_for_each_run() {
    let f = Fixture::new("worktree-retention-redrive");
    let family = "worktree_retention_notice";
    let key = "worktree-head-mismatch-worker";
    let post = |run, text, now| {
        f.store
            .inbox_group_f_notice(
                family,
                key,
                Some("worker"),
                "session",
                &json!({"worker_run":run,"parts":[{"type":"text","text":text}]}),
                now,
            )
            .unwrap()
    };
    let first = post(100, "Kept while reclaiming the inactive worktree", 1_000);
    let CoreNoticeOutcome::Inserted { ref item_id, .. } = first else {
        panic!("first post failed: {first:?}");
    };
    f.store
        .with_conn(|c| {
            c.execute("UPDATE inbox_item SET state='landed', landing_kind='body', terminal_at_ms=1001 WHERE item_id=?1", [item_id])?;
            Ok(())
        })
        .unwrap();
    let original = || {
        f.store
            .inbox_core_item_by_key(family, &format!("{family}:{key}:run:100"))
            .unwrap()
            .unwrap()
    };
    let before = original();
    let logs = Logs::default();
    tracing::subscriber::with_default(logs.clone(), || {
        for now in [2_000, 3_000] {
            let changes = f.changes();
            assert_eq!(
                post(100, "Kept while finalizing the task worktree", now),
                first
            );
            assert_eq!(original(), before);
            assert_eq!(
                f.changes(),
                changes,
                "replayed notice must not write an item or alarm"
            );
            if now == 2_000 {
                // The retained item must still deduplicate after receipt pruning.
                f.store
                    .with_conn(|c| {
                        c.execute("DELETE FROM inbox_receipt WHERE item_id=?1", [item_id])?;
                        Ok(())
                    })
                    .unwrap();
            }
        }
    });
    assert!(logs.0.lock().unwrap().is_empty());

    f.store
        .with_conn(|c| {
            c.execute(
                "UPDATE manager_task SET started_at=4000 WHERE background_task_id='worker'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    assert!(matches!(
        post(4_000, "Kept in a new run", 5_000),
        CoreNoticeOutcome::Inserted { item_id: new_id, .. } if new_id != *item_id
    ));
    assert_eq!(original(), before);
}

#[test]
fn parked_notice_redrive_preserves_boot_adopted_item_in_every_state() {
    for state in ["pending", "unconfirmed", "in_flight", "landed", "retired"] {
        let f = Fixture::new(&format!("inbox-parked-redrive-{state}"));
        assert_eq!(f.store.inbox_adopt_group_f(1_000).unwrap().adopted, 1);
        let item = f.item();
        assert_eq!(
            item.source["payload"]["parts"][0]["text"],
            "The worker is parked. Evidence: host reboot."
        );
        f.store.with_conn(|c| {
            c.execute("UPDATE inbox_item SET state=?2,terminal_at_ms=CASE WHEN ?2 IN ('landed','retired') THEN 1001 END WHERE item_id=?1", params![item.item_id,state])?;
            // Terminal items must still prevent re-posts after receipt pruning.
            if matches!(state, "landed" | "retired") {
                c.execute("DELETE FROM inbox_receipt WHERE item_id=?1", [&item.item_id])?;
            }
            Ok(())
        }).unwrap();
        let before = f.item();
        let changes = f.changes();
        let logs = Logs::default();
        tracing::subscriber::with_default(logs.clone(), || {
            for (index, identity) in [
                "Execution worker",
                "Work wi_one \"Renamed work\" — execution worker",
            ]
            .into_iter()
            .enumerate()
            {
                let outcome = f.post(
                    &Fixture::payload(&format!(
                        "{identity}\nThe worker is parked. Evidence: host reboot."
                    )),
                    2_000 + index as i64,
                );
                assert!(
                    matches!(outcome, CoreNoticeOutcome::Inserted { ref item_id, .. } if item_id == &before.item_id),
                    "{state}: {outcome:?}"
                );
                assert_eq!(f.item(), before);
                assert_eq!(f.changes(), changes, "re-post must not write anything");
                let events = logs.0.lock().unwrap();
                assert_eq!(events.len(), 1, "{events:?}");
                assert_eq!(events[0].0, tracing::Level::DEBUG, "{events:?}");
                assert!(events[0].1.contains(&before.notice.idempotency_key));
            }
        });
        f.store
            .with_conn(|c| {
                let count: i64 =
                    c.query_row("SELECT count(*) FROM inbox_item", [], |r| r.get(0))?;
                assert_eq!(count, 1);
                Ok(())
            })
            .unwrap();
    }
}

#[test]
fn conflicting_legacy_broca_effect_is_retired_once_and_second_pass_is_silent() {
    for (suffix, body, level) in [
        (
            "rendering",
            "Execution worker\nThe worker is parked. Evidence: host reboot.",
            tracing::Level::DEBUG,
        ),
        (
            "different",
            "The worker is parked. Evidence: a genuinely different interruption.",
            tracing::Level::WARN,
        ),
    ] {
        let f = Fixture::new(&format!("inbox-legacy-conflict-{suffix}"));
        assert_eq!(f.store.inbox_adopt_group_f(1_000).unwrap().adopted, 1);
        let before = f.item();
        f.effect(body);
        let logs = Logs::default();
        tracing::subscriber::with_default(logs.clone(), || {
            let report = f.store.inbox_adopt_group_f(2_000).unwrap();
            assert_eq!(
                report,
                AdoptionReport {
                    retired: 1,
                    ..AdoptionReport::default()
                }
            );
            assert_eq!(f.item(), before);
            f.store.with_conn(|c| {
                let effect: (String, String, i64, Option<i64>) = c.query_row(
                    "SELECT status,terminal_reason,settled_at,next_reconcile_at FROM effect_intent WHERE effect_id=?1",
                    [&f.key], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?)))?;
                assert_eq!(effect, ("superseded".into(),"inbox_adopted".into(),2_000,None));
                Ok(())
            }).unwrap();
            {
                let mut events = logs.0.lock().unwrap();
                assert_eq!(events.len(), 1, "{events:?}");
                assert_eq!(events[0].0, level, "{events:?}");
                assert!(events[0].1.contains(&before.notice.idempotency_key));
                events.clear();
            }
            let changes = f.changes();
            assert_eq!(
                f.store.inbox_adopt_group_f(3_000).unwrap(),
                AdoptionReport::default()
            );
            assert_eq!(f.changes(), changes);
            assert_eq!(f.item(), before);
            assert!(logs.0.lock().unwrap().is_empty());
        });
    }
}

#[test]
fn fresh_legacy_broca_effect_keeps_legacy_custody_and_adopts_once() {
    let f = Fixture::new("inbox-legacy-broca-custody");
    f.effect("The worker is parked. Evidence: host reboot.");
    f.store
        .with_conn(|c| {
            c.execute(
                "UPDATE effect_intent SET status='sent_pending' WHERE effect_id=?1",
                [&f.key],
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(f.store.inbox_adopt_group_f(1_000).unwrap().adopted, 1);
    let item = f.item();
    assert_eq!(
        item.state,
        cortexkit_role_agent_inbox::read::ItemState::Unconfirmed
    );
    assert_eq!(item.legacy_effect_id.as_deref(), Some(f.key.as_str()));
    let changes = f.changes();
    assert_eq!(
        f.store.inbox_adopt_group_f(2_000).unwrap(),
        AdoptionReport::default()
    );
    assert_eq!(f.changes(), changes);
    assert_eq!(f.item(), item);
}

#[test]
fn nonparked_broca_notice_keeps_strict_idempotency() {
    let f = Fixture::new("inbox-nonparked-broca-strict");
    let mut payload = Fixture::payload("The runner is unavailable.");
    payload["broca_notice"] = json!("runner_outage");
    assert!(matches!(
        f.post(&payload, 1_000),
        CoreNoticeOutcome::Inserted { .. }
    ));
    let before = f.item();
    payload["parts"][0]["text"] = json!("A different outage.");
    let logs = Logs::default();
    let outcome = tracing::subscriber::with_default(logs.clone(), || f.post(&payload, 2_000));
    assert_eq!(
        outcome,
        CoreNoticeOutcome::Refused {
            code: "idempotency_conflict".into()
        }
    );
    assert_eq!(f.item(), before);
    let events = logs.0.lock().unwrap();
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(events[0].0, tracing::Level::ERROR);
}

#[test]
fn correction_nudge_read_seeks_open_states_instead_of_head_history() {
    let dir = ScratchDir::new("inbox-correction-nudge-plan");
    let store = open_migrated_for_tests(&dev_descriptor(
        "inbox-correction-nudge-plan",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    let plan = store
        .with_read(|c| {
            c.prepare(&format!(
                "EXPLAIN QUERY PLAN {PENDING_CORRECTION_NUDGES_SQL}"
            ))?
            .query_map(params!["head", "agent"], |r| r.get::<_, String>(3))?
            .collect::<rusqlite::Result<Vec<_>>>()
        })
        .unwrap();
    // Without the state bound the search stops at (target_kind, target_id) and
    // reads every landed item the head ever received.
    assert!(
        plan.iter().any(|step| step
            == "SEARCH inbox_item USING INDEX inbox_item_due (target_kind=? AND target_id=? AND state=?)"),
        "{plan:?}"
    );
}

#[test]
fn core_notice_key_lookups_keep_overflow_index_without_inspecting_bindings() {
    let dir = ScratchDir::new("core-notice-key-plan");
    let store = open_migrated_for_tests(&dev_descriptor(
        "core-notice-key-plan",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    store.with_read(|conn| {
        for family in ["worker_completion", "worktree_retention_notice", "campaign_notice"] {
            for sql in [
                core_notice_key_sql!(family, "SELECT EXISTS(SELECT 1", ")"),
                core_notice_key_sql!(family, "SELECT item_id", " ORDER BY insert_seq DESC LIMIT 1"),
                core_notice_key_sql!(family, "SELECT item_id", " ORDER BY insert_seq LIMIT 1"),
            ] {
                let plan = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                    .query_map(params![family, "notice-key"], |row| row.get::<_, String>(3))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                if family == "campaign_notice" {
                    assert!(plan.iter().any(|step| step.contains("inbox_item_sender")), "{plan:?}");
                } else {
                    assert!(plan.iter().any(|step| step.contains("inbox_worktree_overflow_notice_idx (delegated_source=? AND idempotency_key=?)")), "{plan:?}");
                    assert!(!plan.iter().any(|step| step.contains("TEMP B-TREE")), "{plan:?}");
                }
            }
        }
        Ok(())
    }).unwrap();
}

#[test]
fn worktree_overflow_notice_landing_seeks_both_keys_and_keeps_landing_order() {
    let dir = ScratchDir::new("worktree-overflow-notice-plan");
    let store = open_migrated_for_tests(&dev_descriptor(
        "worktree-overflow-notice-plan",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    let plan = store
        .with_read(|c| {
            c.prepare(&format!(
                "EXPLAIN QUERY PLAN {WORKTREE_OVERFLOW_NOTICE_LANDING_SQL}"
            ))?
            .query_map(params!["absent-completion", "absent-retention"], |r| {
                r.get::<_, String>(3)
            })?
            .collect::<rusqlite::Result<Vec<_>>>()
        })
        .unwrap();
    let inbox_steps: Vec<_> = plan
        .iter()
        .filter(|step| step.contains("inbox_item"))
        .map(String::as_str)
        .collect();
    assert_eq!(
        inbox_steps,
        ["SEARCH inbox_item USING INDEX inbox_worktree_overflow_notice_idx (delegated_source=? AND idempotency_key=?)"; 2],
        "both notice sources must seek their exact key: {plan:?}"
    );

    let landing = || {
        store
            .worktree_overflow_notice_landing("worker", 100, "held")
            .unwrap()
    };
    let insert = |id: &str, principal: &str, source: &str, key: &str, landed_at: Option<i64>| {
        store
            .with_conn(|c| {
                c.execute(
                "INSERT INTO inbox_item(item_id,principal,delegated_source,target_kind,target_id,
                                        family,idempotency_key,notice_json,attention,
                                        deliver_after_ms,state,created_at_ms,read_at_ms)
                 VALUES(?1,?2,?3,'head',?1,?3,?4,'{}','wake',0,?5,0,?6)",
                params![id, principal, source, key,
                        if landed_at.is_some() { "landed" } else { "pending" }, landed_at],
            )
            })
            .unwrap();
    };
    let completion = "worker_completion:worker:100";
    let retention = "worktree_retention_notice:held:run:100";
    insert(
        "other-sender",
        "peer",
        "worker_completion",
        completion,
        Some(1),
    );
    insert(
        "other-run",
        "core",
        "worker_completion",
        "worker_completion:worker:99",
        Some(2),
    );
    assert_eq!(landing(), None);
    insert("pending", "core", "worker_completion", completion, None);
    assert_eq!(landing(), Some(None));
    insert(
        "retained",
        "core",
        "worktree_retention_notice",
        retention,
        Some(300),
    );
    assert_eq!(landing(), Some(Some(300)));
    insert(
        "completed",
        "core",
        "worker_completion",
        completion,
        Some(200),
    );
    assert_eq!(landing(), Some(Some(200)));
}

/// The worker's slot prompt as the refused-send queue leaves it: waiting on `effect`,
/// with the owner not yet told. The queue rebuilds a prompt like this when the
/// runner queues a refused send and then refuses its admission run again.
fn reset_slot_prompt(f: &Fixture, effect: &str) {
    f.store
        .with_conn(|c| {
            c.execute(
                "UPDATE manager_task SET progress_json=?1 WHERE background_task_id='worker'",
                [
                    json!({"slot_prompt":{"text":"","effect_id":effect,"queued_at":1,
                    "run_started_at":100,"refused_sends":[],"refusal_notified":false}})
                    .to_string(),
                ],
            )?;
            Ok(())
        })
        .unwrap();
}

fn refusal_notified(f: &Fixture) -> bool {
    f.store
        .with_conn(|c| {
            c.query_row(
                "SELECT json_extract(progress_json,'$.slot_prompt.refusal_notified') FROM manager_task WHERE background_task_id='worker'",
                [],
                |r| r.get::<_, Option<bool>>(0),
            )
        })
        .unwrap()
        .unwrap_or(false)
}

/// (item id, state, retired reason) of every refused-send notice, oldest first.
fn refusal_rows(f: &Fixture) -> Vec<(String, String, Option<String>)> {
    f.store
        .with_conn(|c| {
            c.prepare("SELECT item_id,state,retired_reason FROM inbox_item WHERE family='launch_refusal_notice' ORDER BY insert_seq")?
                .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
                .collect()
        })
        .unwrap()
}

fn alarm_count(f: &Fixture) -> i64 {
    f.store
        .with_conn(|c| c.query_row("SELECT COUNT(*) FROM inbox_alarm", [], |r| r.get(0)))
        .unwrap()
}

fn post_refused_send(f: &Fixture, effect: &str, send_id: &str, now: i64) -> CoreNoticeOutcome {
    f.store
        .inbox_group_f_notice(
            "launch_refusal_notice",
            &format!("slot-prompt-retrying-{effect}"),
            Some("worker"),
            "session",
            &json!({"parts":[{"type":"text","text":format!("The runner has refused send {send_id}.")}]}),
            now,
        )
        .unwrap()
}

#[test]
fn refused_send_notice_is_posted_once_per_key_in_every_item_state() {
    let f = Fixture::new("refused-send-notice-once");
    reset_slot_prompt(&f, "effect-a");
    let first = post_refused_send(&f, "effect-a", "effect-a-account-after-run-1", 1_000);
    let CoreNoticeOutcome::Inserted {
        item_id: first_id, ..
    } = first.clone()
    else {
        panic!("first notice was not inserted: {first:?}");
    };
    assert!(refusal_notified(&f));
    f.store
        .with_conn(|c| {
            c.execute("UPDATE inbox_item SET state='retired', retired_reason='obsolete', terminal_at_ms=1001 WHERE item_id=?1", [&first_id])?;
            Ok(())
        })
        .unwrap();

    // A different effect has its own key and still gets its own notice.
    reset_slot_prompt(&f, "effect-b");
    let second = post_refused_send(&f, "effect-b", "effect-b-account-after-run-1", 2_000);
    let CoreNoticeOutcome::Inserted {
        item_id: second_id, ..
    } = second.clone()
    else {
        panic!("second effect's notice was not inserted: {second:?}");
    };
    assert_ne!(second_id, first_id);
    assert!(refusal_notified(&f));
    assert_eq!(
        refusal_rows(&f),
        vec![
            (first_id.clone(), "retired".into(), Some("obsolete".into())),
            (second_id.clone(), "pending".into(), None),
        ]
    );
    f.store
        .with_conn(|c| {
            c.execute("UPDATE inbox_item SET state='landed', landing_kind='body', terminal_at_ms=2001 WHERE item_id=?1", [&second_id])?;
            Ok(())
        })
        .unwrap();
    let rows = refusal_rows(&f);
    let alarms = alarm_count(&f);

    // Each retry carries a new send id, so the text differs under the same key.
    // A rebuilt prompt must get its flag back from the existing item, retired or
    // landed, without a second item and without an idempotency conflict.
    let logs = Logs::default();
    tracing::subscriber::with_default(logs.clone(), || {
        reset_slot_prompt(&f, "effect-a");
        assert_eq!(
            post_refused_send(&f, "effect-a", "effect-a-account-after-run-2", 3_000),
            first
        );
        assert!(
            refusal_notified(&f),
            "retired notice still marks the prompt"
        );
        reset_slot_prompt(&f, "effect-b");
        assert_eq!(
            post_refused_send(&f, "effect-b", "effect-b-account-after-run-2", 4_000),
            second
        );
        assert!(refusal_notified(&f), "landed notice still marks the prompt");
    });
    assert_eq!(refusal_rows(&f), rows);
    assert_eq!(alarm_count(&f), alarms);
    assert!(logs.0.lock().unwrap().is_empty(), "{:?}", logs.0);
}

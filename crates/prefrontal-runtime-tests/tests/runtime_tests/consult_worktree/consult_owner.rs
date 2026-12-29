use crate::clock::now_ms;
use crate::llm_runner_consumer::{LlmRunnerLineageRunState, LlmRunnerStatusSnapshot};
use crate::manager_runtime::tests::runtime;
use crate::manager_runtime::ManagerRuntime;
use crate::runtime_tests::consult_worktree::consult::{
    consult_with_due_classify_attempt, create_runtime_consult,
    seed_canceling_fanout_attempt_for_sweep, valid_fanout_verdict_reply,
};
use crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca;
use crate::runtime_tests::spec_campaign::campaign_scaffolding::install_cancel_probe_script;
use crate::schedule_driver_contract;
use prefrontal_campaign::consult::runtime::CONSULT_CANCEL_GRACE_MS;
use prefrontal_core::consult::store::ConsultStore;
use prefrontal_core::consult::types::{
    ConsultPhase, LlmAttemptState, MergeRoundInput, PanelRoundInput,
};
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Duration;

struct ConsultOwnerTestClock {
    epoch: i64,
    start: tokio::time::Instant,
}

impl schedule_driver_contract::RecoveryClock for ConsultOwnerTestClock {
    fn now_ms(&self) -> i64 {
        self.epoch + self.start.elapsed().as_millis() as i64
    }
}

fn consult_owner_runtime() -> Arc<ManagerRuntime> {
    let mut rt = runtime();
    Arc::get_mut(&mut rt).unwrap().shared_ctx.clock = Arc::new(ConsultOwnerTestClock {
        epoch: now_ms(),
        start: tokio::time::Instant::now(),
    });
    rt
}

async fn flush_consult_owner() {
    for _ in 0..200 {
        tokio::task::yield_now().await;
    }
}

fn consult_owner_deadline(rt: &ManagerRuntime) -> Option<i64> {
    rt.store
        .background_pass_checkpoint(prefrontal_core_store::background_pass::PassOwner::Consult)
        .unwrap()
        .next_due_ms
}

#[tokio::test]
async fn quiet_consult_owner_reuses_the_empty_late_verdict_page() {
    let rt = runtime();
    let budget =
        schedule_driver_contract::RecoveryBudget::new(std::num::NonZeroUsize::new(8).unwrap());
    // Only the first pass after a start looks for missing reports.
    rt.campaign
        .run_consult_recovery_rows(rt.owned_campaign_ports(), budget)
        .await;
    let before = rt.store.connection_access_call_count();
    assert_eq!(
        rt.campaign
            .run_consult_recovery_rows(rt.owned_campaign_ports(), budget)
            .await,
        0
    );
    assert_eq!(
        rt.campaign
            .consult_owner_next_action_after(rt.campaign_ports(), now_ms())
            .unwrap(),
        None
    );
    // The owner also asks once whether another computer replaced this one.
    let expected = rt.store.connection_access_call_count() - before + 1;

    let before = rt.store.connection_access_call_count();
    assert_eq!(
        rt.campaign
            .run_consult_owner_pass(rt.owned_campaign_ports())
            .await
            .unwrap(),
        None
    );
    assert_eq!(rt.store.connection_access_call_count() - before, expected,
            "an unchanged quiet pass needs the recovery reads and deadline reads, but no second due page");
}

#[tokio::test]
async fn consult_recovery_dispatch_repairs_use_one_read_per_campaign() {
    let rt = runtime();
    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    // Several campaigns with mixed item and execution fan-out exercise idle
    // recovery. None is an accepted or rejected delivery, so repair must only read.
    let shapes: &[&[usize]] = &[&[1], &[1], &[7], &[1], &[3, 4, 3], &[1], &[2]];
    for (campaign, items) in shapes.iter().enumerate() {
        for (item, &executions) in items.iter().enumerate() {
            let item_id = format!("repair-item-{campaign}-{item}");
            conn.execute("INSERT INTO work_items(id,type,title,status,campaign_id,campaign_revision,campaign_role,created_at,updated_at)
                    VALUES (?1,'task','slice','in_progress',?2,0,?1,1,1)",
                    rusqlite::params![item_id, format!("repair-campaign-{campaign}")]).unwrap();
            for execution in 0..executions {
                let task = format!("repair-task-{campaign}-{item}-{execution}");
                conn.execute("INSERT INTO manager_task(background_task_id,task_state,status_snapshot,time_created,time_updated)
                        VALUES (?1,'running','running',1,1)", [&task]).unwrap();
                conn.execute("INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at)
                        VALUES (?1,?2,?1,1)", rusqlite::params![task,item_id]).unwrap();
            }
        }
    }
    let before = rt.store.connection_access_call_count();
    for campaign in 0..shapes.len() {
        assert!(!rt
            .campaign
            .repair_spec_dispatch_deliveries(
                rt.campaign_ports(),
                &format!("repair-campaign-{campaign}")
            )
            .await
            .unwrap());
    }
    assert_eq!(rt.store.connection_access_call_count()-before, 7,
            "idle dispatch repair must not list each item's executions, read each task evaluation or check out the writer for a no-op settlement (previously 55 calls)");
}

#[test]
fn consult_recovery_preflight_batches_readiness_pause_and_routing() {
    let rt = runtime();
    for i in 0..11 {
        create_runtime_consult(&rt, &format!("preflight-{i}"), &[]);
    }
    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    conn.execute(
        "UPDATE consult SET fire_state='committed' WHERE consult_id='preflight-0'",
        [],
    )
    .unwrap();
    conn.execute(
        "UPDATE consult SET routing_wait_json='{}' WHERE consult_id='preflight-1'",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO consult_pause(pause_id,consult_id,paused_by,paused_at,reason)
            VALUES ('pause-preflight','preflight-2','test',1,'waiting')",
        [],
    )
    .unwrap();
    let before = rt.store.connection_access_call_count();
    for i in 0..11 {
        let (consult, ready, paused, wait) = rt
            .store
            .consult_drive_preflight(&format!("preflight-{i}"))
            .unwrap()
            .unwrap();
        assert_eq!(consult.consult_id, format!("preflight-{i}"));
        assert_eq!(ready, i != 0);
        assert_eq!(paused, i == 2);
        assert_eq!(wait.as_deref(), (i == 1).then_some("{}"));
    }
    assert_eq!(
        rt.store.connection_access_call_count() - before,
        11,
        "four drive gates must share one read, not 44 separate checkouts"
    );
    assert!(rt
        .store
        .consult_drive_preflight("preflight-missing")
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn consult_recovery_pass_batches_admission_reads_for_phase_candidates() {
    let rt = runtime();
    let mut claims = Vec::new();
    for i in 0..11 {
        let id = format!("page-input-{i:02}");
        create_runtime_consult(&rt, &id, &[]);
        claims.push(rt.campaign.consult.claim_drive(&id).unwrap());
    }
    let before = rt.store.connection_access_call_count();
    let (_, progress) = rt
        .campaign
        .run_consult_recovery(rt.owned_campaign_ports())
        .await;
    let calls = rt.store.connection_access_call_count() - before;
    assert_eq!(progress, 0);
    // One of the calls is the start's look for missing reports.
    assert!(calls <= 16, "one finite pass with 11 claimed phase candidates used {calls} store calls; admission must be part of its two pages, not 11 extra reads");
    drop(claims);
}

#[test]
fn consult_drive_retry_holds_only_the_phase_epoch_that_failed() {
    let rt = runtime();
    let now = rt.shared_ctx.clock.now_ms();
    let id = "ct-phase-retry";
    let consult = create_runtime_consult(&rt, id, &[]);
    rt.campaign
        .consult
        .defer_drive_retry(id, consult.phase_epoch, now + 30_000);
    assert!(rt
        .campaign
        .consult_is_drive_cooled(rt.campaign_ports(), id, now + 29_999));
    assert_eq!(
        rt.campaign.consult.recovery_deadline(now),
        Some(now + 30_000)
    );

    rt.store
        .enter_fanout(
            ConsultPhase::Classify,
            consult.phase_epoch,
            &PanelRoundInput {
                consult_id: id.into(),
                round: 0,
                panel_json: "[]".into(),
                runner_up_json: "[]".into(),
                admission_snapshot_ref: "test-phase-retry".into(),
                shortfall_json: None,
                selection_meta_json: None,
            },
            now,
        )
        .unwrap();
    assert!(!rt
        .campaign
        .consult_is_drive_cooled(rt.campaign_ports(), id, now));
    assert_eq!(rt.campaign.consult.recovery_deadline(now), None);

    let fanout = rt.store.get_consult(id).unwrap().unwrap();
    rt.campaign
        .consult
        .defer_drive_retry(id, fanout.phase_epoch, now + 30_000);
    assert!(rt
        .campaign
        .consult_is_drive_cooled(rt.campaign_ports(), id, now));
    rt.store
        .enter_merge(
            ConsultPhase::Fanout,
            fanout.phase_epoch,
            &MergeRoundInput {
                consult_id: id.into(),
                round: 0,
                resolved_requests_json: "[]".into(),
                budget_json: "{}".into(),
                requests: vec![],
            },
            now,
        )
        .unwrap();
    assert!(!rt
        .campaign
        .consult_is_drive_cooled(rt.campaign_ports(), id, now));
    assert_eq!(rt.campaign.consult.recovery_deadline(now), None);

    let merge = rt.store.get_consult(id).unwrap().unwrap();
    rt.campaign
        .consult
        .defer_drive_retry(id, merge.phase_epoch, now + 30_000);
    assert!(rt
        .campaign
        .consult_is_drive_cooled(rt.campaign_ports(), id, now + 29_999));
    assert!(!rt
        .campaign
        .consult_is_drive_cooled(rt.campaign_ports(), id, now + 30_000));
    assert_eq!(rt.campaign.consult.recovery_deadline(now), None);
}

#[tokio::test(start_paused = true)]
async fn consult_owner_unchanged_overdue_rows_finish_one_finite_cycle() {
    use prefrontal_core_store::background_pass::PassOwner;
    let rt = consult_owner_runtime();
    let now = rt.shared_ctx.clock.now_ms();
    let mut claims = Vec::new();
    for i in 0..19 {
        let id = format!("ct-owner-idle-{i:02}");
        consult_with_due_classify_attempt(&rt, &id, &format!("idle-{i:02}"));
        claims.push(rt.campaign.consult.claim_drive(&id).unwrap());
    }
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
        .unwrap()
        .execute("UPDATE llm_attempt SET next_action_at=?1", [now - 1])
        .unwrap();
    let mut owner = crate::background_owner::OwnerLoop::new(PassOwner::Consult);
    assert!(owner
        .run_if_due(&rt.store, now, || rt
            .campaign
            .run_consult_owner_pass(rt.owned_campaign_ports()))
        .await
        .unwrap());
    let (_, progress) = rt
        .campaign
        .run_consult_recovery(rt.owned_campaign_ports())
        .await;
    assert_eq!(
        progress, 0,
        "visiting live rows and losing claims is not progress"
    );
    assert!(!owner
        .run_if_due(&rt.store, now, || rt
            .campaign
            .run_consult_owner_pass(rt.owned_campaign_ports()))
        .await
        .unwrap());
    tokio::time::advance(Duration::from_secs(60)).await;
    assert!(!owner
        .run_if_due(&rt.store, rt.shared_ctx.clock.now_ms(), || rt
            .campaign
            .run_consult_owner_pass(rt.owned_campaign_ports()))
        .await
        .unwrap());
    assert_eq!(consult_owner_deadline(&rt), None);
    drop(claims);
}

async fn consult_owner_orphan_clock_case(kind: &str) {
    let rt = consult_owner_runtime();
    let now = rt.shared_ctx.clock.now_ms();
    let id = "ct-owner-orphan";
    seed_canceling_fanout_attempt_for_sweep(&rt, id, "orphan", now - 600_000, now - 1, now);
    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    conn.execute(
        "UPDATE llm_attempt SET sent_at=NULL,next_action_at=?1 WHERE attempt_id='orphan'",
        [now + 3_600_000],
    )
    .unwrap();
    install_cancel_probe_script(&rt, Some(LlmRunnerLineageRunState::Paused), None, now);
    let delay = match kind {
        "runner" => {
            rt.campaign
                .consult_probe_script
                .lock()
                .unwrap()
                .as_mut()
                .unwrap()
                .status
                .deadline_ms = Some((now + 10_000) as u64);
            10_000
        }
        "account" => {
            let mut script = rt.campaign.consult_probe_script.lock().unwrap();
            let status = &mut script.as_mut().unwrap().status;
            status.pause_reason =
                Some(crate::llm_runner_consumer::LlmRunnerPauseReason::AccountLimit);
            status.resume_not_before_ms = Some((now - 590_000) as u64);
            10_000
        }
        "active" => {
            rt.campaign
                .consult_probe_script
                .lock()
                .unwrap()
                .as_mut()
                .unwrap()
                .status
                .state = Some(LlmRunnerLineageRunState::Active);
            1_000
        }
        "held" => {
            rt.campaign
                .consult_probe_script
                .lock()
                .unwrap()
                .as_mut()
                .unwrap()
                .status = crate::llm_runner_consumer::decode_run_status_with_held_calls_for_test(
                json!({
                    "state":"paused", "held_calls":[{"call_key":"c","tool":"read","provider":"p","reason":"future_wait","held_at_ms":1}]
                }),
                true,
            );
            30_000
        }
        "orphan-grace" => {
            conn.execute(
                "UPDATE llm_attempt SET cancel_requested_at=?1 WHERE attempt_id='orphan'",
                [now],
            )
            .unwrap();
            rt.campaign
                .consult_probe_script
                .lock()
                .unwrap()
                .as_mut()
                .unwrap()
                .status
                .state = Some(LlmRunnerLineageRunState::Idle);
            300_000
        }
        "sent-grace" => {
            conn.execute(
                "UPDATE llm_attempt SET sent_at=?1,cancel_grace_at=?2 WHERE attempt_id='orphan'",
                rusqlite::params![now, now + 10_000],
            )
            .unwrap();
            rt.campaign
                .consult_probe_script
                .lock()
                .unwrap()
                .as_mut()
                .unwrap()
                .status
                .state = Some(LlmRunnerLineageRunState::Idle);
            10_000
        }
        _ => unreachable!(),
    };
    // Keep the ordinary phase drive out of this fixture: the orphan sweep
    // owns the unstamped row even when a foreground drive holds its claim.
    let _claim = rt.campaign.consult.claim_drive(id).unwrap();
    let owner = rt.campaign.spawn_consult_owner(rt.owned_campaign_ports());
    flush_consult_owner().await;
    let due = consult_owner_deadline(&rt).expect("runner wait must expose its boundary");
    assert_eq!(due, now + delay);
    assert_eq!(
        rt.store.get_llm_attempt("orphan").unwrap().unwrap().state,
        LlmAttemptState::Canceling
    );
    if matches!(kind, "active" | "held") {
        // Only the remote status changes. No table write or explicit owner
        // signal is available to announce the end of this runner hold.
        rt.campaign
            .consult_probe_script
            .lock()
            .unwrap()
            .as_mut()
            .unwrap()
            .status = LlmRunnerStatusSnapshot {
            state: Some(LlmRunnerLineageRunState::Idle),
            ..Default::default()
        };
    }
    tokio::time::advance(Duration::from_millis((due - now) as u64)).await;
    flush_consult_owner().await;
    assert_ne!(
        rt.store.get_llm_attempt("orphan").unwrap().unwrap().state,
        LlmAttemptState::Canceling
    );
    owner.abort();
}

#[tokio::test(start_paused = true)]
async fn consult_owner_orphan_runner_deadline_needs_no_input_change() {
    consult_owner_orphan_clock_case("runner").await;
}

#[tokio::test(start_paused = true)]
async fn consult_owner_orphan_account_allowance_needs_no_input_change() {
    consult_owner_orphan_clock_case("account").await;
}

#[tokio::test(start_paused = true)]
async fn consult_owner_orphan_active_retry_needs_no_input_change() {
    consult_owner_orphan_clock_case("active").await;
}

#[tokio::test(start_paused = true)]
async fn consult_owner_orphan_held_call_retry_needs_no_input_change() {
    consult_owner_orphan_clock_case("held").await;
}

#[tokio::test(start_paused = true)]
async fn consult_owner_unstamped_orphan_grace_needs_no_input_change() {
    consult_owner_orphan_clock_case("orphan-grace").await;
}

#[tokio::test(start_paused = true)]
async fn consult_owner_sent_cancel_grace_needs_no_input_change() {
    consult_owner_orphan_clock_case("sent-grace").await;
}

#[tokio::test(start_paused = true)]
async fn consult_owner_cooldown_wakes_without_a_table_change() {
    use prefrontal_core_store::background_pass::PassOwner;
    let rt = consult_owner_runtime();
    let now = rt.shared_ctx.clock.now_ms();
    let id = "ct-owner-cooldown";
    consult_with_due_classify_attempt(&rt, id, "cooldown");
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
        .unwrap()
        .execute("UPDATE llm_attempt SET next_action_at=?1", [now - 1])
        .unwrap();
    for _ in 0..3 {
        rt.campaign.consult.note_drive_cap(id, now);
    }
    let mut owner = crate::background_owner::OwnerLoop::new(PassOwner::Consult);
    owner
        .run_if_due(&rt.store, now, || {
            rt.campaign
                .run_consult_owner_pass(rt.owned_campaign_ports())
        })
        .await
        .unwrap();
    assert_eq!(consult_owner_deadline(&rt), Some(now + 30_000));
    assert!(rt.campaign.consult.is_drive_cooled(id, now));
    tokio::time::advance(Duration::from_millis(29_999)).await;
    assert!(!owner
        .run_if_due(&rt.store, rt.shared_ctx.clock.now_ms(), || rt
            .campaign
            .run_consult_owner_pass(rt.owned_campaign_ports()))
        .await
        .unwrap());
    tokio::time::advance(Duration::from_millis(1)).await;
    assert!(owner
        .run_if_due(&rt.store, rt.shared_ctx.clock.now_ms(), || rt
            .campaign
            .run_consult_owner_pass(rt.owned_campaign_ports()))
        .await
        .unwrap());
    assert!(!rt
        .campaign
        .consult
        .is_drive_cooled(id, rt.shared_ctx.clock.now_ms()));
    assert_eq!(
        rt.store.get_llm_attempt("cooldown").unwrap().unwrap().state,
        LlmAttemptState::Sent
    );
}

#[tokio::test(start_paused = true)]
async fn consult_owner_claim_release_cannot_be_lost_before_or_after_registration() {
    for release_before_pass in [false, true] {
        let rt = consult_owner_runtime();
        let now = rt.shared_ctx.clock.now_ms();
        let id = "ct-owner-claim";
        consult_with_due_classify_attempt(&rt, id, "claim");
        rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
            .unwrap()
            .execute("UPDATE llm_attempt SET next_action_at=?1", [now - 1])
            .unwrap();
        let claim = rt.campaign.consult.claim_drive(id).unwrap();
        let owner = rt.campaign.spawn_consult_owner(rt.owned_campaign_ports());
        if !release_before_pass {
            flush_consult_owner().await;
            assert_eq!(
                rt.store.get_llm_attempt("claim").unwrap().unwrap().state,
                LlmAttemptState::Prepared
            );
            assert_eq!(consult_owner_deadline(&rt), None);
        }
        drop(claim);
        flush_consult_owner().await;
        tokio::time::advance(Duration::from_millis(30_000)).await;
        flush_consult_owner().await;
        assert_eq!(
            rt.store.get_llm_attempt("claim").unwrap().unwrap().state,
            LlmAttemptState::Sent
        );
        owner.abort();
    }
}

fn canceling_attempt_runner(
    rt: &ManagerRuntime,
    status: &'static str,
    result: impl Fn() -> Result<Value, Value> + Send + Sync + 'static,
) -> Arc<ScriptedBroca> {
    let result = Arc::new(result);
    let runner = ScriptedBroca::new(Arc::new(move |_, request| {
        let result = result.clone();
        Box::pin(async move {
            match request["method"].as_str().unwrap() {
                "session.send_status" if status == "active" => {
                    Ok(json!({"state": "active", "run_id": "canceling-run"}))
                }
                "session.send_status" => Ok(
                    json!({"state": "finished", "run_id": "canceling-run", "reason": "completed"}),
                ),
                "run.status" => Ok(json!({"state": status, "run_id": "canceling-run"})),
                "run.result" => result(),
                other => panic!("unexpected runner call during cancel grace: {other}"),
            }
        })
    }));
    *runner.description.lock().unwrap() = json!({
        "majors": [{"version": "llm-runner/v1", "ops": ["session.send_status", "run.status", "run.result"]}],
        "capabilities": ["send_status"]
    });
    rt.work
        .set_llm_runner_consumer_for_test(runner.consumer_with_store(rt.store.clone()));
    runner
}

fn canceling_run_result(text: &str) -> Value {
    json!({"state": "completed", "run_id": "canceling-run",
        "final_message": {"mid": "canceling-reply", "ordinal": 1, "text": text}})
}

fn seed_due_canceling_attempt(rt: &ManagerRuntime, now: i64) {
    seed_canceling_fanout_attempt_for_sweep(
        rt,
        "ct-cancel-recovery",
        "canceling-seat",
        now,
        now + CONSULT_CANCEL_GRACE_MS,
        now,
    );
    rt.store
        .reschedule_llm_attempt("canceling-seat", now, now)
        .unwrap();
}

fn assert_one_canceling_harvest(runner: &ScriptedBroca) {
    let calls = runner.calls.lock().unwrap();
    let methods: Vec<_> = calls
        .iter()
        .filter_map(|(_, _, frame)| frame["method"].as_str())
        .filter(|&method| method != "role.describe")
        .collect();
    assert_eq!(
        methods,
        ["session.send_status", "run.status", "run.result"],
        "one drive should observe the send, probe the run, and harvest its result once"
    );
}

#[tokio::test(start_paused = true)]
async fn consult_prepared_send_waits_for_outer_concurrency_full_reset() {
    let rt = consult_owner_runtime();
    let now = rt.shared_ctx.clock.now_ms();
    let reset = now + 60_000;
    let id = "capacity-classifier";
    consult_with_due_classify_attempt(&rt, "ct-send-capacity", id);
    let attempt = || rt.store.get_llm_attempt(id).unwrap().unwrap();
    let prepared = attempt();
    let refusal = prefrontal_base::llm_runner_consumer::mapped_module_error(
        "session.send",
        subc_protocol::ErrorBody::new("concurrency_full", "capacity occupied")
            .with_detail(json!({"resets_at_ms":reset, "retry_after_secs":2})),
    );
    rt.campaign
        .settle_failed_consult_send(
            rt.owned_campaign_ports(),
            &prepared,
            &prepared,
            refusal,
            now,
        )
        .await;
    let waiting = attempt();
    assert_eq!(waiting.state, LlmAttemptState::Prepared);
    assert_eq!(waiting.next_action_at, reset);
    rt.campaign
        .consult_runtime_drive_due_consult_attempt(rt.owned_campaign_ports(), &waiting, reset - 1)
        .await;
    assert_eq!(attempt().state, LlmAttemptState::Prepared);
    rt.campaign
        .consult_runtime_drive_due_consult_attempt(rt.owned_campaign_ports(), &waiting, reset)
        .await;
    let sent = attempt();
    assert_eq!(sent.state, LlmAttemptState::Sent);
    assert_eq!(sent.send_id, prepared.send_id);
}

#[tokio::test(start_paused = true)]
async fn consult_recovery_canceling_seat_starts_grace_even_without_a_stop_confirmation() {
    use prefrontal_base::llm_runner_consumer::SendStopTarget;
    for (status_code, settled) in [("send_retracted", true), ("transient", false)] {
        let rt = consult_owner_runtime();
        let now = rt.shared_ctx.clock.now_ms();
        seed_due_canceling_attempt(&rt, now);
        rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
            .unwrap()
            .execute(
                "UPDATE llm_attempt SET cancel_grace_at=NULL WHERE attempt_id='canceling-seat'",
                [],
            )
            .unwrap();
        let runner = ScriptedBroca::new(Arc::new(move |_, request| {
            Box::pin(async move {
                match request["method"].as_str().unwrap() {
                    "session.send_status" => Err(json!({"code":status_code,"message":status_code})),
                    "session.retract" => Ok(json!({"state":"not_pending"})),
                    method => panic!("unexpected call while stopping a queued send: {method}"),
                }
            })
        }));
        *runner.description.lock().unwrap() = json!({
            "majors": [{"version":"llm-runner/v1","ops":["session.send_status","session.retract"]}],
            "capabilities": ["send_status", "retract"],
        });
        rt.work
            .set_llm_runner_consumer_for_test(runner.consumer_with_store(rt.store.clone()));
        let attempt = || rt.store.get_llm_attempt("canceling-seat").unwrap().unwrap();
        if settled {
            let row = attempt();
            let pending = json!(SendStopTarget::Pending("submission".into()));
            assert!(rt
                .store
                .checkpoint_consult_send_stop(&row, &row.send_id, &pending)
                .unwrap());
        }

        rt.campaign
            .consult_runtime_drive_canceling_consult_attempt(
                rt.owned_campaign_ports(),
                &attempt(),
                now,
            )
            .await;
        let grace_at = now + CONSULT_CANCEL_GRACE_MS;
        let row = attempt();
        assert_eq!(row.cancel_grace_at, Some(grace_at), "{status_code}");
        let context: Value =
            serde_json::from_str(row.registry_context_json.as_deref().unwrap()).unwrap();
        assert_eq!(
            context["sendStop"]["target"] == json!(SendStopTarget::Settled),
            settled
        );
        assert_eq!(
            runner
                .calls
                .lock()
                .unwrap()
                .iter()
                .filter(|(_, _, frame)| frame["method"] == "session.retract")
                .count(),
            usize::from(settled)
        );

        let _claim = rt
            .campaign
            .consult
            .claim_drive("ct-cancel-recovery")
            .unwrap();
        assert_eq!(
            rt.campaign
                .run_cancel_grace_sweep(rt.owned_campaign_ports(), grace_at - 1)
                .await,
            0
        );
        assert_eq!(
            rt.campaign
                .run_cancel_grace_sweep(rt.owned_campaign_ports(), grace_at)
                .await,
            1
        );
        let row = attempt();
        assert_eq!(row.state, LlmAttemptState::Superseded);
        assert_eq!(
            prefrontal_campaign::consult::query_items::attempt_error_code(&row).as_deref(),
            Some(if settled {
                "cancel_grace_missing_run_superseded"
            } else {
                "cancel_grace_unqueryable_run_superseded"
            })
        );
    }
}

#[tokio::test(start_paused = true)]
async fn consult_recovery_canceling_seat_harvests_once_and_still_rearms_at_grace() {
    let rt = consult_owner_runtime();
    let now = rt.shared_ctx.clock.now_ms();
    let runner = canceling_attempt_runner(&rt, "completed", || Ok(canceling_run_result("")));
    seed_due_canceling_attempt(&rt, now);
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
        .unwrap()
        .execute(
            "UPDATE llm_attempt_body SET send_payload_json=?1 WHERE attempt_id='canceling-seat'",
            [r#"{"prompt":"preserve this frozen request"}"#],
        )
        .unwrap();
    let baseline = rt
        .store
        .get_llm_attempt("canceling-seat")
        .unwrap()
        .unwrap()
        .probe_attempts;

    rt.campaign
        .run_consult_recovery(rt.owned_campaign_ports())
        .await;

    assert_one_canceling_harvest(&runner);
    let attempt = rt.store.get_llm_attempt("canceling-seat").unwrap().unwrap();
    assert_eq!(attempt.state, LlmAttemptState::Canceling);
    assert_eq!(attempt.cancel_grace_at, Some(now + CONSULT_CANCEL_GRACE_MS));
    assert_eq!(attempt.next_action_at, now + CONSULT_CANCEL_GRACE_MS);
    assert_eq!(attempt.probe_attempts, baseline + 1);

    for advance_ms in [1_000, 12_000, 46_000] {
        tokio::time::advance(Duration::from_millis(advance_ms)).await;
        rt.campaign
            .run_consult_recovery(rt.owned_campaign_ports())
            .await;
        assert_one_canceling_harvest(&runner);
        let current = rt.store.get_llm_attempt("canceling-seat").unwrap().unwrap();
        assert_eq!(current.next_action_at, attempt.next_action_at);
        assert_eq!(current.probe_attempts, attempt.probe_attempts);
    }
    // The expiry sweep must rearm the seat even when a foreground claim keeps
    // the new attempt from being sent in this pass.
    let _claim = rt
        .campaign
        .consult
        .claim_drive("ct-cancel-recovery")
        .unwrap();
    tokio::time::advance(Duration::from_millis(1_000)).await;
    rt.campaign
        .run_consult_recovery(rt.owned_campaign_ports())
        .await;

    let snapshot = rt
        .store
        .get_consult_snapshot("ct-cancel-recovery")
        .unwrap()
        .unwrap();
    let predecessor = snapshot
        .attempts
        .iter()
        .find(|row| row.attempt_id == "canceling-seat")
        .unwrap();
    assert_eq!(predecessor.state, LlmAttemptState::Superseded);
    assert_eq!(
        prefrontal_campaign::consult::query_items::attempt_error_code(predecessor).as_deref(),
        Some("cancel_grace_terminal_without_result_superseded")
    );
    assert_eq!(snapshot.attempts.len(), 2);
    let replacement = snapshot
        .attempts
        .iter()
        .find(|row| row.attempt_id != "canceling-seat")
        .unwrap();
    let payload: Value = serde_json::from_str(
        &rt.store
            .get_llm_attempt_payload(&replacement.attempt_id)
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(payload["prompt"], "preserve this frozen request");
    assert!(snapshot
        .attempts
        .iter()
        .any(|row| row.phase == ConsultPhase::Fanout
            && row.subject_key == predecessor.subject_key
            && row.attempt_n == 2
            && row.state == LlmAttemptState::Prepared));
}

#[tokio::test(start_paused = true)]
async fn consult_recovery_canceling_seat_adopts_reply_seen_at_final_probe() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let rt = consult_owner_runtime();
    let now = rt.shared_ctx.clock.now_ms();
    let late = Arc::new(AtomicBool::new(false));
    let visible = late.clone();
    let runner = canceling_attempt_runner(&rt, "completed", move || {
        let text = if visible.load(Ordering::Relaxed) {
            valid_fanout_verdict_reply()
        } else {
            String::new()
        };
        Ok(canceling_run_result(&text))
    });
    seed_due_canceling_attempt(&rt, now);
    rt.campaign
        .run_consult_recovery(rt.owned_campaign_ports())
        .await;
    assert_one_canceling_harvest(&runner);
    let _claim = rt
        .campaign
        .consult
        .claim_drive("ct-cancel-recovery")
        .unwrap();
    runner.calls.lock().unwrap().clear();
    // Reread even if the earlier terminal observation appeared definitive.
    late.store(true, Ordering::Relaxed);
    tokio::time::advance(Duration::from_millis(CONSULT_CANCEL_GRACE_MS as u64)).await;
    rt.campaign
        .run_consult_recovery(rt.owned_campaign_ports())
        .await;

    let snapshot = rt
        .store
        .get_consult_snapshot("ct-cancel-recovery")
        .unwrap()
        .unwrap();
    assert_eq!(
        snapshot.attempts.len(),
        1,
        "no replacement should be launched"
    );
    assert_eq!(snapshot.attempts[0].state, LlmAttemptState::Replied);
    assert_eq!(snapshot.member_verdicts.len(), 1);
    assert_eq!(snapshot.member_verdicts[0].attempt_id, "canceling-seat");
    let calls = runner.calls.lock().unwrap();
    assert_eq!(
        calls
            .iter()
            .filter(|(_, _, frame)| frame["method"] == "run.result")
            .count(),
        1
    );
}

#[tokio::test(start_paused = true)]
async fn consult_recovery_canceling_seat_keeps_retrying_inconclusive_observations() {
    for status in ["active", "completed"] {
        let rt = consult_owner_runtime();
        let now = rt.shared_ctx.clock.now_ms();
        let runner = canceling_attempt_runner(&rt, status, || {
            Err(json!({"code": "read_failed", "message": "run result temporarily unreadable"}))
        });
        seed_due_canceling_attempt(&rt, now);
        for at in [now, now + 1_000] {
            let attempt = rt.store.get_llm_attempt("canceling-seat").unwrap().unwrap();
            assert_eq!(attempt.next_action_at, at);
            let reads = prefrontal_core_store::AlfonsoCoreStore::attempt_body_reads_for_test();
            rt.campaign
                .drive_canceling_consult_attempt(rt.owned_campaign_ports(), &attempt, at)
                .await;
            if status == "active" {
                assert_eq!(
                    prefrontal_core_store::AlfonsoCoreStore::attempt_body_reads_for_test(),
                    reads,
                    "metadata-only probe must not read the frozen body"
                );
            }
            let attempt = rt.store.get_llm_attempt("canceling-seat").unwrap().unwrap();
            assert_eq!(attempt.state, LlmAttemptState::Canceling);
            assert_eq!(attempt.next_action_at, at + 1_000, "{status}");
        }
        let calls = runner.calls.lock().unwrap();
        assert_eq!(
            calls
                .iter()
                .filter(|(_, _, frame)| frame["method"] == "run.status")
                .count(),
            2
        );
        assert_eq!(
            calls
                .iter()
                .filter(|(_, _, frame)| frame["method"] == "run.result")
                .count(),
            if status == "active" { 0 } else { 2 }
        );
    }
}

#[tokio::test(start_paused = true)]
async fn consult_recovery_canceling_seat_does_not_defer_a_changed_turn() {
    let rt = consult_owner_runtime();
    let now = rt.shared_ctx.clock.now_ms();
    let store = rt.store.clone();
    let runner = canceling_attempt_runner(&rt, "completed", move || {
        store
            .with_board_write_for_test(|conn| {
                conn.execute(
                    "UPDATE llm_attempt SET send_id='new-turn' WHERE attempt_id='canceling-seat'",
                    [],
                )
            })
            .unwrap();
        Ok(canceling_run_result(""))
    });
    seed_due_canceling_attempt(&rt, now);
    let attempt = rt.store.get_llm_attempt("canceling-seat").unwrap().unwrap();
    rt.campaign
        .drive_canceling_consult_attempt(rt.owned_campaign_ports(), &attempt, now)
        .await;

    assert_one_canceling_harvest(&runner);
    let attempt = rt.store.get_llm_attempt("canceling-seat").unwrap().unwrap();
    assert_eq!(attempt.send_id, "new-turn");
    assert_eq!(attempt.next_action_at, now + 1_000);
}

#[tokio::test(start_paused = true)]
async fn consult_recovery_canceling_seat_still_harvests_from_the_page_during_routing_wait() {
    let rt = consult_owner_runtime();
    let now = rt.shared_ctx.clock.now_ms();
    let runner = canceling_attempt_runner(&rt, "completed", || {
        Ok(json!({"state": "completed", "run_id": "canceling-run"}))
    });
    seed_due_canceling_attempt(&rt, now);

    // The consult drive returns before reading attempts while routing is on hold.
    // A due cancellation still needs its page probe, independent of routing.
    let retry_at = now + 30_000;
    let wait = crate::routing_wait::RoutingWait {
        reason: "selection_unavailable".into(),
        retry_at,
        deadline: now + 90_000,
        refused_probes: 0,
        provider_gave_no_reset: false,
        reading_resets_at_ms: None,
        provider_resets_at_ms: None,
        pinned_route: None,
        review_hold: None,
    };
    rt.store
        .defer_consult_routing(
            "ct-cancel-recovery",
            Some(&wait.error_json()),
            Some(retry_at),
        )
        .unwrap();

    rt.campaign
        .run_consult_recovery(rt.owned_campaign_ports())
        .await;

    assert_one_canceling_harvest(&runner);
    let attempt = rt.store.get_llm_attempt("canceling-seat").unwrap().unwrap();
    assert_eq!(attempt.state, LlmAttemptState::Canceling);
    assert!(attempt.next_action_at > now && attempt.next_action_at < retry_at);
}

/// A consult in its first panel round with one prepared seat for each attempt id.
fn seed_prepared_seats(rt: &ManagerRuntime, consult_id: &str, attempt_ids: &[String], now: i64) {
    let consult = create_runtime_consult(rt, consult_id, &[]);
    rt.store
        .enter_fanout(
            ConsultPhase::Classify,
            consult.phase_epoch,
            &PanelRoundInput {
                consult_id: consult_id.into(),
                round: 0,
                panel_json: json!([{"routeKey":"mock/member", "promptParams":{}}]).to_string(),
                runner_up_json: "[]".into(),
                admission_snapshot_ref: "ended-consult".into(),
                shortfall_json: None,
                selection_meta_json: None,
            },
            now,
        )
        .unwrap();
    for (slot, attempt_id) in attempt_ids.iter().enumerate() {
        rt.store
            .prepare_llm_attempt(
                &prefrontal_core::consult::types::PrepareLlmAttemptInput {
                    attempt_id: attempt_id.clone(),
                    consult_id: consult_id.into(),
                    phase: ConsultPhase::Fanout,
                    round: 0,
                    subject_key: format!("slot{slot}:mock/member"),
                    attempt_n: 1,
                    input_evidence_watermark: 0,
                    payload_digest: prefrontal_core::consult::payload_digest("{}").unwrap(),
                    send_payload_json: "{}".into(),
                    registry_context_json: None,
                    session_id: format!("session-{attempt_id}"),
                    send_id: format!("send-{attempt_id}"),
                    next_action_at: now,
                },
                now,
            )
            .unwrap();
    }
}

fn save_receipt(rt: &ManagerRuntime, attempt_id: &str, receipt: Value) {
    assert!(rt
        .store
        .record_attempt_broca_receipt(
            attempt_id,
            &format!("send-{attempt_id}"),
            &receipt.to_string(),
            None,
        )
        .unwrap());
}

fn end_consult(rt: &ManagerRuntime, consult_id: &str, now: i64) {
    let epoch = rt
        .store
        .get_consult(consult_id)
        .unwrap()
        .unwrap()
        .phase_epoch;
    assert!(matches!(
        rt.store
            .fail_consult(consult_id, ConsultPhase::Fanout, epoch, "canceled", now)
            .unwrap(),
        prefrontal_core::consult::types::ConsultCasOutcome::Applied { .. }
    ));
}

/// The runs a scripted runner was asked to cancel, sorted.
fn cancelled_runs(runner: &ScriptedBroca) -> Vec<String> {
    let mut runs: Vec<_> = runner
        .calls
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, _, frame)| frame["method"] == "run.cancel")
        .map(|(_, _, frame)| frame["params"]["run_id"].as_str().unwrap().to_owned())
        .collect();
    runs.sort();
    runs
}

#[tokio::test(start_paused = true)]
async fn an_ended_consult_stops_the_seats_whose_send_may_have_arrived() {
    let rt = consult_owner_runtime();
    let now = rt.shared_ctx.clock.now_ms();
    let runner = ScriptedBroca::new(Arc::new(|_, request| {
        Box::pin(async move {
            match request["method"].as_str().unwrap() {
                "session.send_status" => {
                    assert_eq!(request["params"]["send_id"], "send-uncertain");
                    Ok(json!({"state":"active", "run_id":"run-uncertain"}))
                }
                "run.cancel" => Ok(json!({"state":"ack"})),
                method => panic!("unexpected call while stopping an ended consult: {method}"),
            }
        })
    }));
    *runner.description.lock().unwrap() = json!({
        "majors": [{"version":"llm-runner/v1", "ops":["session.send_status"]}],
        "capabilities": ["send_status"],
    });
    rt.work
        .set_llm_runner_consumer_for_test(runner.consumer_with_store(rt.store.clone()));
    let ids = ["never-sent", "answered", "uncertain"].map(str::to_owned);
    seed_prepared_seats(&rt, "ct-ended", &ids, now);
    // The runner's answer is saved before the attempt moves on to `sent`.
    save_receipt(
        &rt,
        "answered",
        json!({"state":"active", "run_id":"run-answered"}),
    );
    save_receipt(&rt, "uncertain", json!({"state":"unknown"}));
    rt.store.record_attempt_unknown_send("uncertain").unwrap();
    rt.store
        .transition_llm_attempt(
            "uncertain",
            prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
            now,
        )
        .unwrap();
    end_consult(&rt, "ct-ended", now);

    for _ in 0..2 {
        rt.campaign
            .run_consult_recovery(rt.owned_campaign_ports())
            .await;
        assert_eq!(cancelled_runs(&runner), ["run-answered", "run-uncertain"]);
    }
    for (id, stopped) in [
        ("never-sent", false),
        ("answered", true),
        ("uncertain", true),
    ] {
        let attempt = rt.store.get_llm_attempt(id).unwrap().unwrap();
        assert_eq!(attempt.state, LlmAttemptState::Superseded, "{id}");
        assert_eq!(attempt.cancel_grace_at.is_some(), stopped, "{id}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_stop_nobody_confirms_holds_up_neither_live_seats_nor_the_stops_behind_it() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    let rt = consult_owner_runtime();
    let now = rt.shared_ctx.clock.now_ms();
    let reachable = Arc::new(AtomicBool::new(false));
    let running = Arc::new(AtomicUsize::new(0));
    let most = Arc::new(AtomicUsize::new(0));
    let runner = ScriptedBroca::new(Arc::new({
        let (reachable, running, most) = (reachable.clone(), running.clone(), most.clone());
        move |_, request| {
            let (reachable, running, most) = (reachable.clone(), running.clone(), most.clone());
            Box::pin(async move {
                let run = request["params"]["run_id"].clone();
                match request["method"].as_str().unwrap() {
                    "run.cancel" => {
                        most.fetch_max(
                            running.fetch_add(1, Ordering::SeqCst) + 1,
                            Ordering::SeqCst,
                        );
                        tokio::time::sleep(Duration::from_millis(10)).await;
                        running.fetch_sub(1, Ordering::SeqCst);
                        let stops = run == "run-stop-16" || reachable.load(Ordering::SeqCst);
                        Ok(json!({"state": if stops { "ack" } else { "not_active" }}))
                    }
                    "run.status" => Ok(json!({"state":"active", "run_id":run})),
                    method => panic!("unexpected call while stopping an ended consult: {method}"),
                }
            })
        }
    }));
    rt.work
        .set_llm_runner_consumer_for_test(runner.consumer_with_store(rt.store.clone()));
    // One stop more than the queue reads at a time, and only that last one succeeds.
    let ids: Vec<String> = (0..17).map(|n| format!("stop-{n:02}")).collect();
    seed_prepared_seats(&rt, "ct-stop-queue", &ids, now);
    for id in &ids {
        save_receipt(
            &rt,
            id,
            json!({"state":"active", "run_id":format!("run-{id}")}),
        );
    }
    end_consult(&rt, "ct-stop-queue", now);
    let stopped = || {
        ids.iter()
            .filter(|id| {
                let attempt = rt.store.get_llm_attempt(id).unwrap().unwrap();
                attempt.cancel_grace_at.is_some()
            })
            .cloned()
            .collect::<Vec<_>>()
    };

    // The pass that serves live seats ends before the slow stops do.
    rt.campaign
        .run_consult_owner_pass(rt.owned_campaign_ports())
        .await
        .unwrap();
    assert!(stopped().is_empty());
    // The next pass leaves that round alone. All 17 are tried once in it, and none of the
    // sixteen that failed is tried again before its time.
    for _ in 0..2 {
        rt.campaign
            .run_consult_recovery(rt.owned_campaign_ports())
            .await;
        assert_eq!(stopped(), ["stop-16"]);
        assert_eq!(cancelled_runs(&runner).len(), 17);
    }
    assert_eq!(most.load(Ordering::SeqCst), 4);
    let clock = &rt.shared_ctx.clock;
    let due = rt
        .campaign
        .consult
        .recovery_deadline(clock.now_ms())
        .expect("the owner wakes for the next try");
    assert!((now + 30_000..=clock.now_ms() + 30_000).contains(&due));

    reachable.store(true, Ordering::SeqCst);
    tokio::time::advance(Duration::from_secs(30)).await;
    rt.campaign
        .run_consult_recovery(rt.owned_campaign_ports())
        .await;
    assert_eq!(stopped(), ids);
    assert_eq!(cancelled_runs(&runner).len(), 17 + 16);
}

fn seed_merging_campaign(rt: &Arc<ManagerRuntime>, id: &str) {
    crate::test_runtime::specs::create_test_campaign(rt, id, now_ms());
    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    conn.execute(
        "UPDATE consult SET consult_kind='spec',phase='merge',round=0,phase_epoch=4 WHERE consult_id=?1",
        [id],
    )
    .unwrap();
    conn.execute(
        "UPDATE campaign SET phase='merge',round_cursor=0,phase_epoch=4 WHERE campaign_id=?1",
        [id],
    )
    .unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_parked_report_approval_does_not_hold_up_a_due_stop() {
    use crate::projects_consumer::*;
    use crate::task_lifecycle::launch_admission::tests::SingleRootAuthority;
    use prefrontal_campaign::consult::runtime::published_consult_output_path;
    use std::{
        future::Future,
        pin::Pin,
        sync::atomic::{AtomicUsize, Ordering},
    };
    use tokio::sync::Notify;

    static AUTHORITY: SingleRootAuthority = SingleRootAuthority;

    #[derive(Default)]
    struct ParkedApproval {
        calls: AtomicUsize,
        started: Notify,
        release: Notify,
    }
    impl ProjectsConsumer for ParkedApproval {
        fn resolve<'a>(
            &'a self,
            root: &'a str,
        ) -> Pin<Box<dyn Future<Output = Option<ProjectsResolveResult>> + Send + 'a>> {
            AUTHORITY.resolve(root)
        }

        fn is_connected(&self) -> bool {
            true
        }

        fn resolve_admission<'a>(
            &'a self,
            root: &'a str,
            binding: Option<&'a ExecutionBinding>,
        ) -> Pin<Box<dyn Future<Output = ProjectAdmission> + Send + 'a>> {
            Box::pin(async move {
                if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
                    self.started.notify_one();
                    self.release.notified().await;
                }
                AUTHORITY.resolve_admission(root, binding).await
            })
        }
    }

    let rt = consult_owner_runtime();
    rt.store.register_inbox_test_heads_for_parents().unwrap();
    rt.campaign.consult.use_manual_drives_for_test();
    let project = rt.core_ctx.project_root.to_string_lossy();
    let missing = ["ct-parked-report", "ct-same-folder-report"].map(|id| {
        create_runtime_consult(&rt, id, &[]);
        published_consult_output_path(&project, id)
    });
    for (id, path) in ["ct-parked-report", "ct-same-folder-report"]
        .into_iter()
        .zip(&missing)
    {
        assert_eq!(
            rt.campaign
                .athena_cancel_op(rt.owned_campaign_ports(), json!({"consultId": id}))
                .await
                .unwrap()["state"],
            "canceled"
        );
        std::fs::remove_file(path).unwrap();
    }

    let now = rt.shared_ctx.clock.now_ms();
    let runner = ScriptedBroca::new(Arc::new(|_, request| {
        Box::pin(async move {
            assert_eq!(request["method"], "run.cancel");
            Ok(json!({"state":"ack"}))
        })
    }));
    rt.work
        .set_llm_runner_consumer_for_test(runner.consumer_with_store(rt.store.clone()));
    seed_prepared_seats(
        &rt,
        "ct-stop-beside-reports",
        &["seat-beside-reports".into()],
        now,
    );
    save_receipt(
        &rt,
        "seat-beside-reports",
        json!({"state":"active", "run_id":"run-beside-reports"}),
    );
    end_consult(&rt, "ct-stop-beside-reports", now);
    let approval = Arc::new(ParkedApproval::default());
    rt.core_ctx.projects_consumer.store(approval.clone());

    tokio::time::timeout(Duration::from_secs(1), async {
        tokio::join!(
            rt.campaign.run_consult_recovery(rt.owned_campaign_ports()),
            approval.started.notified(),
        );
    })
    .await
    .expect("the recovery pass and stop finish while approval is parked");
    assert_eq!(cancelled_runs(&runner), ["run-beside-reports"]);
    assert!(missing.iter().all(|path| !path.exists()));
    rt.campaign
        .run_consult_owner_pass(rt.owned_campaign_ports())
        .await
        .unwrap();
    assert!(missing.iter().all(|path| !path.exists()));
    approval.release.notify_one();
    tokio::time::timeout(Duration::from_secs(1), async {
        while !missing.iter().all(|path| path.is_file()) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("both reports are rebuilt after approval");
    assert_eq!(approval.calls.load(Ordering::SeqCst), 1);
}

/// The owner's notice is stored together with the failure. If the report can't be
/// written into its folder, although the folder is there, the notice must not name it.
#[cfg(unix)]
#[tokio::test]
async fn a_failed_campaign_names_no_report_that_could_not_be_written() {
    use prefrontal_campaign::consult::runtime::published_consult_output_path;
    use std::os::unix::fs::PermissionsExt;

    let rt = runtime();
    rt.store.register_inbox_test_heads_for_parents().unwrap();
    rt.campaign.consult.use_manual_drives_for_test();
    let id = "ct_report_unwritable";
    seed_merging_campaign(&rt, id);
    let report = published_consult_output_path(&rt.core_ctx.project_root.to_string_lossy(), id);
    let folder = report.parent().unwrap();
    std::fs::create_dir_all(folder).unwrap();
    std::fs::set_permissions(folder, std::fs::Permissions::from_mode(0o555)).unwrap();
    let reply = rt
        .campaign
        .athena_cancel_op(rt.owned_campaign_ports(), json!({"consultId": id}))
        .await;
    std::fs::set_permissions(folder, std::fs::Permissions::from_mode(0o755)).unwrap();
    assert_eq!(reply.unwrap()["state"], "canceled");
    assert!(!report.exists());

    let payload: String = rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
        .unwrap()
        .query_row(
            "SELECT json_extract(source_json,'$.payload') FROM inbox_item
             WHERE family='spec_caller_notice' AND json_extract(source_json,'$.key')=?1",
            [prefrontal_core_store::inbox::spec_failure_notice_key(id)],
            |row| row.get(0),
        )
        .unwrap();
    let payload: Value = serde_json::from_str(&payload).unwrap();
    assert!(payload["path"].is_null(), "{payload}");
    let text = payload["parts"][0]["text"].as_str().unwrap();
    assert!(
        text.contains("The failure report could not be published.") && !text.contains("Output:"),
        "{text}"
    );
}

/// A program can stop between a consult's ending and the move of its report. The
/// owner's notice then names a file that isn't there, and the next start has to
/// put it in place: the staged report of the ending that won, or one written
/// again from the store. What a losing call left behind is never used.
#[tokio::test]
async fn a_start_puts_the_reports_in_place_that_ended_consults_promised() {
    use prefrontal_campaign::consult::runtime::published_consult_output_path;

    let rt = runtime();
    rt.store.register_inbox_test_heads_for_parents().unwrap();
    rt.campaign.consult.use_manual_drives_for_test();
    let (staged, lost, spec) = ("ct-report-staged", "ct-report-lost", "ct_report_spec");
    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    for id in [staged, lost] {
        create_runtime_consult(&rt, id, &[]);
    }
    seed_merging_campaign(&rt, spec);

    let project = rt.core_ctx.project_root.to_string_lossy().into_owned();
    let report = |id: &str| published_consult_output_path(&project, id);
    let mut published = Vec::new();
    for id in [staged, lost, spec] {
        let reply = rt
            .campaign
            .athena_cancel_op(rt.owned_campaign_ports(), json!({"consultId": id}))
            .await
            .unwrap();
        assert_eq!(reply["state"], "canceled", "{id}: {reply}");
        published.push(std::fs::read_to_string(report(id)).unwrap());
    }

    // Undo the last step of each ending, as a crash right before it would.
    for id in [staged, lost] {
        let folder = report(id).with_file_name(format!(".consult-{id}.1.999.tmp"));
        std::fs::create_dir(&folder).unwrap();
        std::fs::write(
            folder.join(report(id).file_name().unwrap()),
            "a losing report",
        )
        .unwrap();
    }
    let folder: String = conn
        .query_row(
            "SELECT json_extract(source_json,'$.staged') FROM inbox_item
             WHERE family='consult_completion' AND json_extract(source_json,'$.consult_id')=?1",
            [staged],
            |row| row.get(0),
        )
        .unwrap();
    let folder = report(staged).with_file_name(folder);
    std::fs::create_dir(&folder).unwrap();
    std::fs::rename(
        report(staged),
        folder.join(report(staged).file_name().unwrap()),
    )
    .unwrap();
    std::fs::remove_file(report(lost)).unwrap();
    std::fs::remove_file(report(spec)).unwrap();

    rt.campaign
        .run_consult_report_recovery(rt.owned_campaign_ports().as_ref())
        .await;

    assert_eq!(
        std::fs::read_to_string(report(staged)).unwrap(),
        published[0]
    );
    assert!(!folder.exists());
    let rebuilt = std::fs::read_to_string(report(lost)).unwrap();
    assert!(
        rebuilt.contains(lost) && rebuilt.contains("canceled"),
        "{rebuilt}"
    );
    let rebuilt = std::fs::read_to_string(report(spec)).unwrap();
    assert!(
        rebuilt.contains("The spec campaign stopped because canceled."),
        "{rebuilt}"
    );
    let notices: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM inbox_item WHERE family='spec_caller_notice'
             AND json_extract(source_json,'$.key')=?1",
            [prefrontal_core_store::inbox::spec_failure_notice_key(spec)],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(notices, 1, "the owner was told when the campaign ended");
}

#[tokio::test]
async fn report_recovery_recreates_a_removed_task_outputs_directory() {
    use prefrontal_campaign::consult::runtime::published_consult_output_path;

    let rt = runtime();
    rt.store.register_inbox_test_heads_for_parents().unwrap();
    rt.campaign.consult.use_manual_drives_for_test();
    let (consult, campaign) = ("ct-report-parent-lost", "ct_report_parent_lost");
    create_runtime_consult(&rt, consult, &[]);
    seed_merging_campaign(&rt, campaign);
    let project = rt.core_ctx.project_root.to_string_lossy();
    let report = |id| published_consult_output_path(&project, id);
    for id in [consult, campaign] {
        assert_eq!(
            rt.campaign
                .athena_cancel_op(rt.owned_campaign_ports(), json!({"consultId":id}))
                .await
                .unwrap()["state"],
            "canceled"
        );
        assert!(report(id).is_file());
    }
    let output = report(consult);
    std::fs::remove_dir_all(output.parent().unwrap()).unwrap();
    rt.campaign
        .run_consult_report_recovery(rt.owned_campaign_ports().as_ref())
        .await;

    assert!(std::fs::read_to_string(output).unwrap().contains(consult));
    assert!(std::fs::read_to_string(report(campaign))
        .unwrap()
        .contains("The spec campaign stopped because canceled."));
}

/// Another project's checkout can stand at a consult's address by the time its
/// report is written. The report then goes to private storage, at the end of the
/// consult as well as after a restart, and the notice names it there.
#[tokio::test]
async fn a_report_stays_out_of_a_folder_that_belongs_to_another_project() {
    use crate::task_lifecycle::launch_admission::tests::FixtureRootAuthority;
    use prefrontal_campaign::consult::runtime::{
        default_task_output_directory, published_consult_output_path,
    };

    let rt = runtime();
    rt.store.register_inbox_test_heads_for_parents().unwrap();
    rt.campaign.consult.use_manual_drives_for_test();
    let (before, after) = ("ct-report-before-move", "ct-report-after-move");
    let campaign = "ct_report_before_move";
    let project = rt.core_ctx.project_root.to_string_lossy().into_owned();
    let repository = rt
        .core_ctx
        .project_root
        .join(".cortexkit/prefrontal/task-outputs");
    let private = |id: &str| default_task_output_directory().join(format!("consult-{id}.md"));
    for id in [before, after] {
        create_runtime_consult(&rt, id, &[]);
    }
    let cancel = |id: &'static str| {
        rt.campaign
            .athena_cancel_op(rt.owned_campaign_ports(), json!({"consultId": id}))
    };
    seed_merging_campaign(&rt, campaign);
    let promised = |id: &str| repository.join(format!("consult-{id}.md"));
    for id in [before, campaign] {
        assert_eq!(cancel(id).await.unwrap()["state"], "canceled");
        assert!(promised(id).is_file());
    }

    rt.core_ctx
        .projects_consumer
        .store(Arc::new(FixtureRootAuthority(
            "another-project".into(),
            Some(true),
        )));
    assert_eq!(cancel(after).await.unwrap()["state"], "canceled");
    assert!(private(after).is_file());
    assert!(!promised(after).exists());
    let (_, payload) = crate::inbox::family_a::notice_for_tests(
        &rt.store,
        "consult_completion",
        "consult_id",
        after,
    )
    .unwrap();
    let output = format!("Output: {}", private(after).display());
    assert!(
        payload["parts"][0]["text"]
            .as_str()
            .unwrap()
            .contains(&output),
        "{payload}"
    );

    for id in [before, campaign] {
        std::fs::remove_file(promised(id)).unwrap();
    }
    rt.campaign
        .run_consult_report_recovery(rt.owned_campaign_ports().as_ref())
        .await;
    for id in [before, campaign] {
        assert!(!promised(id).exists());
        assert!(private(id).is_file());
        assert_eq!(published_consult_output_path(&project, id), private(id));
    }
}

/// The notice about a consult's end is stored before its report is in place. If the
/// last step fails, the owner keeps trying with growing pauses, without a restart.
#[tokio::test(start_paused = true)]
async fn a_report_that_could_not_be_published_is_tried_again_until_it_is() {
    use prefrontal_campaign::consult::runtime::published_consult_output_path;

    let rt = consult_owner_runtime();
    rt.store.register_inbox_test_heads_for_parents().unwrap();
    rt.campaign.consult.use_manual_drives_for_test();
    let id = "ct-report-unpublished";
    create_runtime_consult(&rt, id, &[]);
    let report = published_consult_output_path(&rt.core_ctx.project_root.to_string_lossy(), id);
    // A folder with the report's name fails the final rename.
    std::fs::create_dir_all(&report).unwrap();
    let reply = rt
        .campaign
        .athena_cancel_op(rt.owned_campaign_ports(), json!({"consultId": id}))
        .await
        .unwrap();
    assert_eq!(reply["state"], "canceled");

    let clock = &rt.shared_ctx.clock;
    for pause in [30_000, 60_000] {
        rt.campaign
            .run_consult_report_recovery(rt.owned_campaign_ports().as_ref())
            .await;
        assert!(report.is_dir());
        let now = clock.now_ms();
        let due = rt.campaign.consult.recovery_deadline(now).unwrap() - now;
        assert!((pause - 1_000..=pause).contains(&due), "{due} of {pause}");
        if pause == 30_000 {
            tokio::time::advance(Duration::from_millis(30_000)).await;
        }
    }
    std::fs::remove_dir(&report).unwrap();
    rt.campaign
        .run_consult_report_recovery(rt.owned_campaign_ports().as_ref())
        .await;
    assert!(!report.exists(), "the pause isn't over");
    tokio::time::advance(Duration::from_millis(60_000)).await;
    rt.campaign
        .run_consult_report_recovery(rt.owned_campaign_ports().as_ref())
        .await;
    assert!(std::fs::read_to_string(&report).unwrap().contains(id));
    assert_eq!(rt.campaign.consult.recovery_deadline(clock.now_ms()), None);
}

/// A start rebuilds an empty report, and finds one whose notice has the path only in
/// the payload it renders from, as older versions wrote it. A report that somebody
/// shortened is theirs and stays.
#[tokio::test]
async fn a_start_repairs_an_empty_report_and_keeps_a_shortened_one() {
    use prefrontal_campaign::consult::runtime::published_consult_output_path;

    let rt = runtime();
    rt.store.register_inbox_test_heads_for_parents().unwrap();
    rt.campaign.consult.use_manual_drives_for_test();
    let (empty, older) = ("ct-report-empty", "ct-report-older");
    let (short, short_spec) = ("ct-report-short", "ct_report_short_spec");
    let project = rt.core_ctx.project_root.to_string_lossy().into_owned();
    let report = |id: &str| published_consult_output_path(&project, id);
    seed_merging_campaign(&rt, short_spec);
    for id in [empty, older, short] {
        create_runtime_consult(&rt, id, &[]);
    }
    for id in [empty, older, short, short_spec] {
        let reply = rt
            .campaign
            .athena_cancel_op(rt.owned_campaign_ports(), json!({"consultId": id}))
            .await
            .unwrap();
        assert_eq!(reply["state"], "canceled", "{id}: {reply}");
    }
    std::fs::write(report(empty), "").unwrap();
    for id in [short, short_spec] {
        std::fs::write(report(id), "# Still open").unwrap();
    }
    std::fs::remove_file(report(older)).unwrap();
    let rewritten = rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
        .unwrap()
        .execute(
            "UPDATE inbox_item
             SET source_json=json_remove(source_json,'$.path','$.staged','$.report_bytes')
             WHERE family='consult_completion' AND json_extract(source_json,'$.consult_id')=?1",
            [older],
        )
        .unwrap();
    assert_eq!(rewritten, 1);

    rt.campaign
        .run_consult_report_recovery(rt.owned_campaign_ports().as_ref())
        .await;
    for id in [short, short_spec] {
        assert_eq!(std::fs::read_to_string(report(id)).unwrap(), "# Still open");
    }
    for id in [empty, older] {
        let rebuilt = std::fs::read_to_string(report(id)).unwrap();
        assert!(
            rebuilt.contains(id) && rebuilt.contains("canceled"),
            "{rebuilt}"
        );
    }

    let restarted = prefrontal_campaign::campaign::CampaignService::new(
        rt.campaign.ctx.clone(),
        rt.work.clone(),
    );
    let before = rt.store.connection_access_call_count();
    restarted
        .run_consult_report_recovery(rt.owned_campaign_ports().as_ref())
        .await;
    assert_eq!(
        rt.store.connection_access_call_count() - before,
        1,
        "the page read is enough when every announced file is already there"
    );
}

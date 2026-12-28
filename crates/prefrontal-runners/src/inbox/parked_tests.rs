use super::*;
use cortexkit_role_agent_inbox::post::{Content, Notice};
use prefrontal_core::manager::{canonical::CanonicalEvent, CanonicalStatus};
use prefrontal_core_store::{
    inbox::{
        head_catalog::{
            HeadCatalogChange, HeadCatalogKind, HeadCatalogPolicyRecord, HeadCatalogRefusal,
            HeadCatalogRefusalProof, HeadCatalogScope, HeadCatalogState,
            HEAD_CATALOG_SNAPSHOT_VERSION,
        },
        DndLayerKey, InboxContext, ReceiptOutcome, ReturnCause, RUNNER_HEAD_ADAPTER,
    },
    runner_head::{RunnerHeadAccountWait, RunnerHeadObservation},
    wake_policy::{UpsertWakePolicyInput, WakeScopeKind},
    ScratchDir,
};
use serde_json::json;
use std::{collections::BTreeMap, sync::Mutex};

use crate::{
    llm_runner_consumer::catalog_policy::{
        CatalogContinuationTexts, CatalogPolicy, CatalogTrust, CatalogTrustReader,
    },
    session_activity::SessionActivityTracker,
};

const START: i64 = 10_000;

#[derive(Default)]
struct Sender(Mutex<Vec<InboxAttempt>>);

impl InboxAdapter for Sender {
    fn wire_request(&self, _: &InboxAttempt, _: &[u8]) -> Value {
        json!({"model":{"provider":"fictional","model":"selected"}})
    }

    fn send(&self, attempt: &InboxAttempt) {
        self.0.lock().unwrap().push(attempt.clone());
    }
}

struct History {
    store: Arc<AlfonsoCoreStore>,
    tracker: Arc<SessionActivityTracker>,
    scheduler: InboxScheduler,
    state: SchedulerState,
    sender: Arc<Sender>,
    attempts: Vec<InboxAttempt>,
    items: HashMap<String, String>,
    parking: bool,
    catalog: Vec<(HeadCatalogScope, HeadCatalogPolicyRecord)>,
    catalog_refusals: usize,
    _scratch: ScratchDir,
}

struct NoCatalogNetwork;

impl CatalogTrustReader for NoCatalogNetwork {
    fn read(
        &self,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = CatalogTrust> + Send + '_>> {
        panic!("the history supplies catalog receipts without a network read")
    }
}

fn head(n: usize) -> String {
    format!("head-{n:02}")
}

impl History {
    fn new(heads: usize, parking: bool) -> Self {
        let scratch = ScratchDir::new("parked-inbox-history");
        let store = Arc::new(
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "parked-inbox",
                scratch.join("store.db").to_string_lossy(),
            ))
            .unwrap(),
        );
        for n in 0..heads {
            let id = head(n);
            store
                .register_inbox_test_head(&id, "opencode2", &format!("ses_{id}"))
                .unwrap();
        }
        store.with_board_write_for_test(|c| {
            c.execute_batch(
                "INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,project_root,model_json,plan_json,plan_identity,host_started_at_ms,adopted_at_ms,created_at_ms,updated_at_ms)
                  SELECT agent_id,'fixture-runner','opencode2','ses_'||agent_id,'/fixture','{\"provider\":\"fictional\",\"model\":\"selected\"}','{}','plan',1,1,1,1 FROM agent;
                 INSERT INTO runner_head_observation(agent_id,observation_json)
                 SELECT agent_id,'{}' FROM runner_head_binding;",
            )
        }).unwrap();
        assert_eq!(
            store
                .inbox_target_residence(&InboxTarget::Head(head(0)))
                .unwrap()
                .unwrap()
                .harness,
            RUNNER_HEAD_ADAPTER
        );
        store.enable_inbox_account_gate();
        let tracker = Arc::new(SessionActivityTracker::default());
        let sender = Arc::new(Sender::default());
        let scheduler = InboxScheduler::new(
            Arc::clone(&store),
            Arc::new(SessionActivityObserver::new(Arc::clone(&tracker))),
            Arc::new(render::EmptyTemplateCatalog),
            Arc::new(super::super::family_f::OperationalReadiness::new(
                Arc::clone(&store),
                Arc::clone(&tracker),
            )),
        )
        .with_adapter(
            TargetKind::Head,
            RUNNER_HEAD_ADAPTER,
            Arc::clone(&sender) as Arc<dyn InboxAdapter>,
        )
        .with_head_catalog(Some(Arc::new(CatalogPolicy::with_clock(
            Arc::new(NoCatalogNetwork),
            CatalogContinuationTexts::standard(),
            || START,
        ))));
        Self {
            store,
            tracker,
            scheduler,
            state: SchedulerState::default(),
            sender,
            attempts: Vec::new(),
            items: HashMap::new(),
            parking,
            catalog: Vec::new(),
            catalog_refusals: 0,
            _scratch: scratch,
        }
    }

    fn post(
        &mut self,
        head: &str,
        key: &str,
        family: &str,
        attention: Attention,
        now: i64,
        due: Option<i64>,
        source: Value,
    ) {
        let mut notice = Notice::new(key, Content::text(key), attention);
        notice.deliver_after_ms = due.map(|at| at as u64);
        notice.expires_at_ms = Some(now.saturating_add(38_000) as u64);
        let result = self
            .store
            .inbox_insert(
                &InboxContext::core(family, attention).with_source(source, false),
                &InboxTarget::Head(head.into()),
                &notice,
                &[],
                now,
            )
            .unwrap()
            .unwrap();
        if let Some(item) = result.item_id {
            self.items.insert(item, key.to_owned());
        }
    }

    async fn pass(&mut self, now: i64) -> PassReport {
        let mut pass = self.state.begin_pass(&self.store).await;
        if !self.parking {
            pass.state.parking.disable();
        }
        let report = self
            .scheduler
            .run_shared_pass_in(&mut pass, &self.tracker, now, None)
            .await
            .unwrap();
        assert_eq!(report.failures, 0);
        assert!(
            report.next_due.as_ref().is_none_or(Result::is_ok),
            "{:?}",
            report.next_due
        );
        pass.finish();
        self.attempts = std::mem::take(&mut *self.sender.0.lock().unwrap());
        report
    }

    fn policy(&self, id: &str, action: UrgencyAction, now: i64) {
        self.store
            .upsert_wake_policy(&UpsertWakePolicyInput {
                scope_kind: WakeScopeKind::Agent,
                scope_key: id.into(),
                source_kind: WakeSourceKind::ExternalEvent,
                source_key: "fixture".into(),
                urgency_action: Some(action),
                min_interval_ms: Some(5_000),
                coalesce_window_ms: None,
                debounce_ms: None,
                debounce_cap_ms: None,
                quiet_start_local: None,
                quiet_end_local: None,
                quiet_zone: None,
                break_through: None,
                created_by: "fixture".into(),
                now,
            })
            .unwrap();
    }

    fn activity(&self, id: &str, active: bool, now: i64) {
        self.tracker.observe(
            &CanonicalEvent::SessionStatus {
                session_id: format!("ses_{id}"),
                status: if active {
                    CanonicalStatus::Active
                } else {
                    CanonicalStatus::Idle
                },
            },
            now,
        );
        self.store.wake_inbox_pass();
        let binding = self.store.runner_head_binding(id).unwrap().unwrap();
        let reading = self.store.runner_head_observation(id).unwrap();
        assert!(self
            .store
            .record_runner_head_observation(
                &binding,
                &RunnerHeadObservation {
                    busy: Some(active),
                    observed_at_ms: Some(now),
                    ..reading
                },
            )
            .unwrap());
    }

    fn account(&self, id: &str, reserve: bool, now: i64) {
        self.account_for_run(id, reserve.then_some("interrupted"), now);
    }

    fn account_for_run(&self, id: &str, run: Option<&str>, now: i64) {
        let binding = self.store.runner_head_binding(id).unwrap().unwrap();
        let mut reading = self.store.runner_head_observation(id).unwrap();
        reading.account_wait_continuation = run.map(|run| RunnerHeadAccountWait {
            run_id: run.into(),
            due_at_ms: now + 8_000,
            account_resets_at_ms: None,
            provider_code: "usage_limit".into(),
            account_ref: None,
            provider: Some("fictional".into()),
            model: Some(binding.model.clone()),
            native_session: Some(binding.native_session.clone()),
            plan_identity: Some(binding.plan_identity.clone()),
            residence_epoch: None,
            routing_block_seen: false,
            supply_changed_at_ms: None,
            outage: false,
        });
        assert!(self
            .store
            .record_runner_head_observation(&binding, &reading)
            .unwrap());
    }

    fn log_reasons(&self) -> BTreeMap<String, std::collections::BTreeSet<String>> {
        self.state
            .hold_logs
            .items
            .lock()
            .unwrap()
            .iter()
            .map(|(item, reasons)| (self.items[item].clone(), reasons.iter().cloned().collect()))
            .collect()
    }

    fn catalog_refusal(&mut self, attempt: &InboxAttempt, now: i64, expect_applied: bool) {
        let wire: Value = serde_json::from_str(include_str!(
            "../../test-vectors/runner-catalog-withdrawn.json"
        ))
        .unwrap();
        let Some(scope) = HeadCatalogScope::of_attempt(attempt) else {
            assert!(!expect_applied, "catalog refusal needs a runner attempt");
            return;
        };
        let id = format!("fixture-catalog-{}", attempt.send_id);
        let policy = HeadCatalogPolicyRecord {
            hold_id: id.clone(),
            revision: 0,
            state: HeadCatalogState::Waiting,
            blocked_send_id: Some(attempt.send_id.clone()),
            blocked_run_id: None,
            stopped_run_id: None,
            snapshot_version: HEAD_CATALOG_SNAPSHOT_VERSION,
            snapshot: Some(json!({"id":id,"state":"waiting","revision":0}).to_string()),
        };
        let change = self
            .store
            .inbox_head_catalog_refused(
                &attempt.attempt_id,
                &HeadCatalogRefusal {
                    send_id: attempt.send_id.clone(),
                    proof: HeadCatalogRefusalProof::Direct {
                        error: wire["refused_sends"][0].clone(),
                    },
                },
                None,
                &policy,
                false,
                now,
            )
            .unwrap();
        if change == HeadCatalogChange::Applied {
            self.catalog_refusals += 1;
            self.catalog.push((scope, policy));
        }
        if expect_applied {
            assert_eq!(change, HeadCatalogChange::Applied);
        }
    }

    fn catalog_release(&mut self, now: i64) {
        for (scope, mut policy) in std::mem::take(&mut self.catalog) {
            let Some(hold) = self
                .store
                .inbox_head_catalog_hold(&scope, HeadCatalogKind::PendingInbox)
                .unwrap()
            else {
                continue;
            };
            policy.state = HeadCatalogState::Released;
            policy.revision = 1;
            policy.snapshot =
                Some(json!({"id":policy.hold_id,"state":"released","revision":1}).to_string());
            self.store
                .inbox_head_catalog_apply_check(&hold, &policy, None, now)
                .unwrap();
        }
        self.store
            .background_pass_changed(prefrontal_core_store::background_pass::PassOwner::Inbox)
            .unwrap();
    }

    fn room_backfill(&self, id: &str, now: i64) {
        let room = format!("room-{id}");
        self.store.with_board_write_for_test(|c| {
            c.execute("INSERT OR IGNORE INTO rooms(room_id,mode,title,created_by_harness,created_by_session_id,state,
                min_quorum,start_deadline_at,entry_grace_ms,stage_timeout_ms,adjourn_deadline_ms,
                max_meeting_lifetime_ms,start_policy,created_at,updated_at,state_changed_at)
                VALUES(?1,'meeting',?1,'opencode','chair','active',1,0,0,0,0,7200000,'start_without',1,1,1)", [&room])?;
            c.execute("INSERT OR IGNORE INTO room_members(room_id,harness,session_id,agent_id,role,rsvp,created_at,updated_at,member_key)
                VALUES(?1,'opencode2','ses_'||?2,?2,'member','accepted',1,1,'agent:'||length(?2)||':'||?2)", rusqlite::params![room,id])?;
            c.execute("INSERT INTO room_events(room_id,seq,kind,author_kind,body_json,created_at)
                SELECT ?1,COALESCE(max(seq),0)+1,'post','agent','{\"text\":\"historical alert\",\"urgent\":true}',?2 FROM room_events WHERE room_id=?1", rusqlite::params![room,now])?;
            c.execute("UPDATE room_members SET inbox_backfill_through_seq=(SELECT max(seq) FROM room_events WHERE room_id=?1) WHERE room_id=?1 AND agent_id=?2", rusqlite::params![room,id])?;
            Ok(())
        }).unwrap();
    }

    fn step(&mut self, n: usize, op: usize, seed: u64, step: usize, now: i64) {
        let id = head(n);
        let key = format!("{seed}/{step}");
        let notice = |this: &mut Self, family, attention, due, source| {
            this.post(&id, &key, family, attention, now, due, source)
        };
        if seed == 1 && step == 2 {
            assert_eq!(
                self.attempts.len(),
                1,
                "the opening wake must reach a runner before withdrawal"
            );
        }
        for attempt in std::mem::take(&mut self.attempts) {
            if op == 21 {
                self.catalog_refusal(&attempt, now, seed == 1 && step == 2);
                continue;
            }
            let outcome = if op == 11 {
                ReceiptOutcome::Unsent(ReturnCause::RetryAt {
                    retry_at_ms: now + 5_000,
                })
            } else {
                ReceiptOutcome::Landed
            };
            self.store
                .inbox_returned_send_receipt(&attempt.attempt_id, &outcome, now, None)
                .unwrap();
        }
        match op {
            0 => notice(self, "fixture", Attention::Ride, None, Value::Null),
            1 => notice(
                self,
                "fixture",
                Attention::Wake,
                Some(now + 4_000),
                json!({"wake_policy":{"source_kind":"external_event","source_key":"fixture"}}),
            ),
            2 => notice(
                self,
                "peer_message",
                Attention::Wake,
                None,
                json!({"urgency":"low","sent_at_ms":now}),
            ),
            3 => {
                if let Some(item) = self
                    .store
                    .inbox_pending_items(&InboxTarget::Head(id.clone()))
                    .unwrap()
                    .first()
                {
                    self.store.inbox_read_item(&id, &item.item_id, now).unwrap();
                }
            }
            4 => self.activity(&id, false, now),
            5 => self.activity(&id, true, now),
            6 => {
                self.store
                    .inbox_dnd_set(&DndLayerKey::UserAgent(id), now + 9_000, now)
                    .unwrap()
                    .unwrap();
            }
            7 => {
                self.store
                    .inbox_dnd_clear(&DndLayerKey::UserAgent(id), now)
                    .unwrap();
            }
            8 => self.policy(&id, UrgencyAction::Piggyback, now),
            9 => self.policy(&id, UrgencyAction::Wake, now),
            10 => {
                self.store.with_board_write_for_test(|c| c.execute("UPDATE agent_residence SET residence_epoch=residence_epoch+1 WHERE agent_id=?1", [&id])).unwrap();
            }
            11 => {} // The prior send, if any, was refused above.
            12 => self.account(&id, true, now),
            13 => self.account(&id, false, now),
            14 => {
                self.store.inbox_supply_changed(now).unwrap();
            }
            15 => {
                self.store
                    .background_pass_changed(
                        prefrontal_core_store::background_pass::PassOwner::Inbox,
                    )
                    .unwrap();
            }
            16 => {} // Only the clock advances.
            17 => {
                let run = format!("interrupted-{seed}-{step}");
                self.account_for_run(&id, Some(&run), now);
                let key = prefrontal_core_store::inbox::account_continuation::key(
                    &format!("ses_{id}"),
                    &run,
                );
                self.post(
                    &id,
                    &key,
                    prefrontal_core_store::inbox::account_continuation::FAMILY,
                    Attention::Wake,
                    now,
                    Some(now + 8_000),
                    json!({"run_id": run}),
                );
            }
            18 => {
                self.store
                    .inbox_dnd_set(&DndLayerKey::MoveHold(id), now + 9_000, now)
                    .unwrap()
                    .unwrap();
            }
            19 => {
                self.store
                    .inbox_dnd_clear(&DndLayerKey::MoveHold(id), now)
                    .unwrap();
            }
            20 => notice(
                self,
                "worker_stall_notice",
                Attention::Ride,
                None,
                json!({"task_id":"fixture-worker"}),
            ),
            21 => {} // The prior send, if any, received the catalog refusal above.
            22 => self.catalog_release(now),
            23 => self.room_backfill(&id, now),
            24 => notice(self, "fixture", Attention::Wake, None, Value::Null),
            _ => unreachable!(),
        }
    }
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

#[test]
fn inbox_scheduler_generated_history_matches_always_visiting() {
    // Both stores and their caches persist across seeds, so the cost is the
    // decisions under test rather than hundreds of migration runs.
    let rt = runtime();
    let mut optimized = History::new(3, true);
    let mut reference = History::new(3, false);
    let mut now = START;
    let mut operations = [0; 25];
    for seed in 1_u64..=256 {
        let step_history = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut rng = seed.wrapping_mul(0x9e3779b97f4a7c15);
            for step in 0..12 {
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                // Begin with an actual send withdrawal; random receipt
                // operations also exercise races and stale outcomes.
                let (n, op) = if seed == 1 && step < 4 {
                    (0, [5, 24, 21, 22][step])
                } else {
                    ((rng >> 16) as usize % 3, (rng as usize) % operations.len())
                };
                operations[op] += 1;
                now += 2_001 + (rng >> 32) as i64 % 8_000;
                optimized.step(n, op, seed, step, now);
                reference.step(n, op, seed, step, now);
                let a = rt.block_on(optimized.pass(now));
                let b = rt.block_on(reference.pass(now));
                assert_eq!(
                    (a.claimed, a.sent, a.swept, a.next_due),
                    (b.claimed, b.sent, b.swept, b.next_due),
                    "seed={seed} step={step} op={op}"
                );
                let sent = |h: &History| {
                    h.attempts
                        .iter()
                        .map(|a| (a.target.clone(), a.trigger, a.bytes.clone()))
                        .collect::<Vec<_>>()
                };
                assert_eq!(
                    sent(&optimized),
                    sent(&reference),
                    "seed={seed} step={step} op={op}"
                );
                assert_eq!(
                    optimized.log_reasons(),
                    reference.log_reasons(),
                    "seed={seed} step={step} op={op}"
                );
            }
        }));
        if let Err(panic) = step_history {
            eprintln!("inbox scheduler generated history failed at seed {seed}");
            std::panic::resume_unwind(panic);
        }
    }
    assert!(
        operations.iter().all(|count| *count > 0),
        "operation coverage: {operations:?}"
    );
    assert!(
        optimized.catalog_refusals > 0,
        "the history must settle a real catalog refusal"
    );
    assert_eq!(optimized.catalog_refusals, reference.catalog_refusals);
}

#[test]
fn inbox_scheduler_only_reads_reminder_holds_for_listed_head_families() {
    let mut f = History::new(1, true);
    f.post(
        &head(0),
        "fixture",
        "fixture",
        Attention::Ride,
        START,
        None,
        Value::Null,
    );
    let mut item = f
        .store
        .inbox_pending_items(&InboxTarget::Head(head(0)))
        .unwrap()
        .pop()
        .unwrap();
    item.source = json!({"task_id":"test-task", "owned_execution":{"kind":"task", "execution_id":"test-task"}});
    let readiness = super::super::family_b::PauseAwareReadiness::new(Arc::clone(&f.store));
    use prefrontal_core_store::inbox::{
        GROUP_B_FAMILIES, GROUP_D_FAMILIES, GROUP_E_FAMILIES, GROUP_F_FAMILIES,
    };
    for family in GROUP_B_FAMILIES
        .iter()
        .chain(GROUP_D_FAMILIES)
        .chain(GROUP_E_FAMILIES)
        .chain(GROUP_F_FAMILIES)
        .copied()
        .chain([
            "worker_stall_notice",
            "owned_execution_stall",
            "unknown_family",
            "peer_message",
            "room_post",
        ])
    {
        item.family = family.to_owned();
        let (_, reads) = prefrontal_core_store::measure_pooled_reads_for_test(|| {
            readiness.readiness(&item, START)
        });
        assert_eq!(
            reads.statements,
            usize::from(matches!(
                family,
                "worker_stall_notice" | "owned_execution_stall"
            )),
            "unexpected reminder-hold read for {family}"
        );
    }
}

#[tokio::test]
async fn inbox_scheduler_dnd_and_policy_changes_revisit_parked_heads() {
    let mut f = History::new(2, true);
    let waiting = head(0);
    f.activity(&waiting, true, START);
    f.policy(&waiting, UrgencyAction::Piggyback, START);
    f.post(
        &waiting,
        "wake policy held",
        "fixture",
        Attention::Wake,
        START,
        None,
        json!({"wake_policy":{"source_kind":"external_event","source_key":"fixture"}}),
    );
    let sleeping = head(1);
    f.activity(&sleeping, true, START);
    let sleep = DndLayerKey::AgentSelf(sleeping.clone());
    f.store
        .inbox_dnd_set(&sleep, START + 10_000, START)
        .unwrap()
        .unwrap();
    // Isolate the layer as an input: leaving an uncovered episode would
    // create a release in the claim instead of ordinary delivery.
    f.store
        .with_board_write_for_test(|c| {
            c.execute(
                "DELETE FROM inbox_dnd_interval WHERE agent_id=?1",
                [&sleeping],
            )
        })
        .unwrap();
    f.post(
        &sleeping,
        "self hold",
        "fixture",
        Attention::Wake,
        START,
        None,
        Value::Null,
    );
    assert_eq!(f.pass(START).await.sent, 0);
    assert_eq!(f.pass(START + 2_500).await.sent, 0);
    assert_eq!(
        f.state.take_parking_metrics().visited(),
        2,
        "the second pass skipped both"
    );

    f.policy(&waiting, UrgencyAction::Wake, START + 3_000);
    assert_eq!(f.pass(START + 3_000).await.sent, 1);
    assert_eq!(f.attempts[0].target, InboxTarget::Head(waiting));
    assert_eq!(f.state.take_parking_metrics().everybody, 2);

    f.store
        .with_board_write_for_test(|c| {
            c.execute(
                "DELETE FROM inbox_dnd_layer WHERE layer='agent_self' AND agent_id=?1",
                [&sleeping],
            )
        })
        .unwrap();
    assert_eq!(f.pass(START + 6_000).await.sent, 1);
    assert_eq!(f.attempts[0].target, InboxTarget::Head(sleeping));
    assert_eq!(f.state.take_parking_metrics().everybody, 1);
}

#[test]
fn inbox_scheduler_one_changed_head_does_not_read_the_other_32() {
    let rt = runtime();
    let measure = |heads, parking| {
        let mut f = History::new(heads, parking);
        for n in 0..heads {
            f.post(
                &head(n),
                &format!("waiting-{n}"),
                "fixture",
                Attention::Ride,
                START,
                None,
                Value::Null,
            );
        }
        rt.block_on(f.pass(START));
        f.state.take_parking_metrics();
        f.store.inbox_changed_for(&InboxTarget::Head(head(0)));
        let (report, cost) = prefrontal_core_store::measure_pooled_reads_for_test(|| {
            rt.block_on(f.pass(START + 3_000))
        });
        assert_eq!(report.sent, 0);
        (f.state.take_parking_metrics(), cost)
    };
    let (baseline, before) = measure(33, false);
    let (parked, after) = measure(33, true);
    let (single, single_cost) = measure(1, true);
    eprintln!("inbox selection only: 33 heads baseline {baseline:?} {before:?}, parked {parked:?} {after:?}; 1 head parked {single:?} {single_cost:?}");
    assert_eq!(
        (
            baseline.visited(),
            parked.pending,
            parked.visited(),
            parked.named
        ),
        (33, 33, 1, 1)
    );
    assert_eq!(single.visited(), 1);
    assert_eq!(after.statements, single_cost.statements);
    assert!(after.statements < before.statements);
}

#[tokio::test]
async fn inbox_scheduler_new_backfill_range_visits_only_its_parked_head() {
    let mut f = History::new(2, true);
    for n in 0..2 {
        f.post(
            &head(n),
            &format!("wait-{n}"),
            "fixture",
            Attention::Ride,
            START,
            None,
            Value::Null,
        );
    }
    assert_eq!(f.pass(START).await.sent, 0);
    f.state.take_parking_metrics();
    f.room_backfill(&head(0), START + 1_000);
    assert!(f.store.inbox_has_unfinished_room_facts(&head(0)).unwrap());
    assert_eq!(f.pass(START + 1_000).await.sent, 0);
    let metrics = f.state.take_parking_metrics();
    assert_eq!(
        (metrics.pending, metrics.visited(), metrics.named),
        (2, 1, 1)
    );
    assert!(!f.store.inbox_has_unfinished_room_facts(&head(0)).unwrap());
}

#[tokio::test]
async fn inbox_scheduler_marks_during_selection_survive_both_sides() {
    let mut f = History::new(2, true);
    f.activity(&head(0), true, START);
    f.activity(&head(1), true, START);
    f.post(
        &head(0),
        "wait-a",
        "fixture",
        Attention::Ride,
        START,
        None,
        Value::Null,
    );
    f.post(
        &head(1),
        "wait-b",
        "fixture",
        Attention::Ride,
        START,
        None,
        Value::Null,
    );
    assert_eq!(f.pass(START).await.sent, 0);
    f.state.take_parking_metrics();
    f.store.inbox_changed_for(&InboxTarget::Head(head(0)));

    let mut pass = f.state.begin_pass(&f.store).await;
    let includes = |target: &InboxTarget| target == &InboxTarget::Head(head(0));
    let rest = |target: &InboxTarget| !includes(target);
    let pending = Mutex::default();
    let post = |target, text| {
        f.store
            .inbox_insert(
                &InboxContext::core("fixture", Attention::Wake),
                &InboxTarget::Head(head(target)),
                &Notice::new(text, Content::text(text), Attention::Wake),
                &[],
                START + 1_000,
            )
            .unwrap()
            .unwrap()
    };
    post(1, "after taking marks");
    let early = f
        .scheduler
        .run_shared_pass_in(
            &mut pass,
            &f.tracker,
            START + 1_000,
            Some(SplitSelection {
                includes: &includes,
                pending: &pending,
                final_side: false,
            }),
        )
        .await
        .unwrap();
    assert_eq!(early.sent, 0);
    assert_eq!(early.next_due, Some(Ok(Some(START + 38_000))));
    post(0, "after visiting early side");
    pass.finish();
    assert_eq!(f.state.take_parking_metrics().named, 1);

    let mut pass = f.state.begin_pass(&f.store).await;
    let late = f
        .scheduler
        .run_shared_pass_in(
            &mut pass,
            &f.tracker,
            START + 1_000,
            Some(SplitSelection {
                includes: &rest,
                pending: &pending,
                final_side: true,
            }),
        )
        .await
        .unwrap();
    assert_eq!(late.sent, 1);
    pass.finish();
    assert_eq!(f.state.take_parking_metrics().named, 1);

    let report = f.pass(START + 3_500).await;
    assert_eq!(report.sent, 1);
}

#[test]
fn inbox_scheduler_missing_signal_is_reported_once_and_forgets_the_park() {
    struct HiddenReadiness(Arc<std::sync::atomic::AtomicBool>);
    impl FamilyReadiness for HiddenReadiness {
        fn readiness(&self, _: &InboxItem, _: i64) -> Readiness {
            if self.0.load(std::sync::atomic::Ordering::Relaxed) {
                Readiness::Ready
            } else {
                Readiness::NotReady
            }
        }
    }
    let rt = runtime();
    let mut f = History::new(1, true);
    let ready = Arc::new(std::sync::atomic::AtomicBool::new(false));
    f.scheduler.families = Arc::new(HiddenReadiness(Arc::clone(&ready)));
    f.store
        .inbox_insert(
            &InboxContext::core("fixture", Attention::Wake),
            &InboxTarget::Head(head(0)),
            &Notice::new("held", Content::text("held"), Attention::Wake),
            &[],
            START,
        )
        .unwrap()
        .unwrap();
    assert_eq!(rt.block_on(f.pass(START)).sent, 0);
    ready.store(true, std::sync::atomic::Ordering::Relaxed);
    assert_eq!(rt.block_on(f.pass(START + 59_999)).sent, 0);
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        rt.block_on(f.pass(START + 60_000))
    }));
    let panic = result.expect_err("a real plan triggered by the safety net is a missed signal");
    assert!(panic
        .downcast_ref::<String>()
        .unwrap()
        .contains("became ready without a wake"));
    assert_eq!(f.state.take_parking_metrics().missed_wakes, 1);
    assert_eq!(rt.block_on(f.pass(START + 61_000)).sent, 1);
    assert_eq!(f.state.take_parking_metrics().missed_wakes, 0);
}

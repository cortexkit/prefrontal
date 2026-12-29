use std::{collections::HashSet, future::Future, pin::Pin, sync::Arc};

use prefrontal_core::write_ledger::{store_labelled, with_store_label};
use prefrontal_core_store::{inbox::InboxTarget, AlfonsoCoreStore, CoreStoreError};

use crate::{
    clock::now_ms,
    core_context::CoreContext,
    inbox::{
        account_check::{AccountPoolReader, RoutingPoolReader},
        release::ReleaseDriver,
        scheduler::{InboxScheduler, SchedulerState, SplitSelection},
    },
    inbox_service::InboxService,
    manager_runtime::ManagerRuntime,
    session_activity::SessionActivityTracker,
};

/// A runtime starts without the Routing check, so that tests never read a real
/// Routing service. Production adds it in
/// [`ManagerRuntime::check_routing_before_inbox_retries`].
pub(crate) fn compose(ctx: Arc<CoreContext>) -> Arc<InboxService> {
    compose_with_reader(ctx, None, Arc::new(now_ms))
}

impl ManagerRuntime {
    /// Ask Routing whether a model's accounts are all exhausted before the
    /// inbox retries a turn that ended for that reason. Call once, at startup.
    pub fn check_routing_before_inbox_retries(&self) {
        self.inbox.scheduler_state().configure_account_gate(
            &self.store,
            Some(Arc::new(RoutingPoolReader::new(
                self.core_ctx.connection_file.clone(),
                Arc::clone(&self.core_ctx.catalog_consumer),
            ))),
            Arc::new(now_ms),
        );
    }
}

fn compose_with_reader(
    ctx: Arc<CoreContext>,
    reader: Option<Arc<dyn AccountPoolReader>>,
    clock: crate::inbox::account_gate::AccountGateClock,
) -> Arc<InboxService> {
    let inbox = Arc::new(InboxService::new(Arc::clone(&ctx)));
    inbox
        .scheduler_state()
        .configure_account_gate(&ctx.store, reader, clock);
    inbox
}

type ReceiptResult = Result<(), CoreStoreError>;
pub(crate) type ReceiptOverlap<'a> = (
    &'a HashSet<String>,
    Pin<&'a mut (dyn Future<Output = ReceiptResult> + Send)>,
);

pub(crate) async fn run_pass(
    store: &Arc<AlfonsoCoreStore>,
    state: &SchedulerState,
    tracker: &SessionActivityTracker,
    scheduler: &Arc<InboxScheduler>,
    releases: Arc<ReleaseDriver>,
    subphase: &(impl Fn(&str) -> String + Sync),
    overlap: Option<ReceiptOverlap<'_>>,
) -> (
    usize,
    Option<Result<Option<i64>, String>>,
    Option<i64>,
    bool,
    ReceiptResult,
) {
    run_pass_at(
        store, state, tracker, scheduler, releases, subphase, now_ms, overlap,
    )
    .await
}

async fn run_pass_at(
    store: &Arc<AlfonsoCoreStore>,
    state: &SchedulerState,
    tracker: &SessionActivityTracker,
    scheduler: &Arc<InboxScheduler>,
    releases: Arc<ReleaseDriver>,
    subphase: &(impl Fn(&str) -> String + Sync),
    clock: impl Fn() -> i64 + Send + Sync,
    overlap: Option<ReceiptOverlap<'_>>,
) -> (
    usize,
    Option<Result<Option<i64>, String>>,
    Option<i64>,
    bool,
    ReceiptResult,
) {
    let (mut selection, receipts) = if let Some((heads, receipts)) = overlap {
        let deferred = |target: &InboxTarget| match target {
            InboxTarget::Head(head) => heads.contains(head),
            InboxTarget::Worker(_) => false,
        };
        let early = |target: &InboxTarget| !deferred(target);
        let pending = std::sync::Mutex::default();
        let early_scope = SplitSelection {
            includes: &early,
            pending: &pending,
            final_side: false,
        };
        let (receipts, early) = tokio::join!(biased; receipts, select_deliveries(
            store, state, tracker, scheduler, &releases, subphase, &clock, Some(early_scope),
        ));
        let mut late = select_deliveries(
            store,
            state,
            tracker,
            scheduler,
            &releases,
            subphase,
            &clock,
            Some(SplitSelection {
                includes: &deferred,
                pending: &pending,
                final_side: true,
            }),
        )
        .await;
        late.rows += early.rows;
        late.failed |= early.failed;
        // The late side does not select early targets. If one became due
        // while the receipt was pending, its early clock must start another pass.
        late.due = late
            .due
            .into_iter()
            .chain(early.due)
            .chain(early.policy_due.and_then(Result::ok).flatten())
            .min();
        late.account_candidates.extend(early.account_candidates);
        (late, receipts)
    } else {
        (
            select_deliveries(
                store, state, tracker, scheduler, &releases, subphase, &clock, None,
            )
            .await,
            Ok(()),
        )
    };
    match state.schedule_account_checks(
        store,
        scheduler,
        &releases,
        &selection.account_candidates,
        clock(),
    ) {
        Ok(at) => selection.due = selection.due.into_iter().chain(at).min(),
        Err(error) => {
            selection.failed = true;
            eprintln!("[inbox] account-check scheduling failed: {error}");
        }
    }
    if selection.failed || receipts.is_err() {
        state.invalidate_parking();
    }
    (
        selection.rows,
        selection.policy_due,
        selection.due,
        selection.failed,
        receipts,
    )
}

struct Selection {
    rows: usize,
    policy_due: Option<Result<Option<i64>, String>>,
    due: Option<i64>,
    failed: bool,
    account_candidates: Vec<prefrontal_core_store::inbox::InboxRelease>,
}

async fn select_deliveries(
    store: &AlfonsoCoreStore,
    state: &SchedulerState,
    tracker: &SessionActivityTracker,
    scheduler: &InboxScheduler,
    releases: &ReleaseDriver,
    subphase: &(impl Fn(&str) -> String + Sync),
    clock: &(impl Fn() -> i64 + Sync),
    scope: Option<SplitSelection<'_>>,
) -> Selection {
    let mut pass = state.begin_pass(store).await;
    let mut failed = false;
    let mut next_due = None;
    // Process items held together during Sleep before selecting ordinary deliveries.
    let (released, account_candidates) = match with_store_label(subphase("release"), || {
        if let Some(scope) = scope {
            releases.run_pass_evaluating_account_waits_where(clock(), |head| {
                (scope.includes)(&InboxTarget::Head(head.to_owned()))
            })
        } else {
            releases.run_pass_evaluating_account_waits(clock())
        }
    }) {
        Ok((report, candidates)) => {
            failed |= report.failures > 0;
            next_due = report.next_due_ms;
            (report.claimed + report.closed + report.sent, candidates)
        }
        Err(error) => {
            failed = true;
            eprintln!("[inbox] DND release pass failed: {error}");
            (0, Vec::new())
        }
    };
    let mut pass_deadline = None;
    let scheduled = match store_labelled(
        subphase("schedule"),
        scheduler.run_shared_pass_in(&mut pass, tracker, clock(), scope),
    )
    .await
    {
        Ok(report) => {
            failed |= report.failures > 0 || report.next_due.as_ref().is_some_and(Result::is_err);
            pass_deadline = report.next_due;
            report.swept + report.claimed
        }
        Err(error) => {
            failed = true;
            eprintln!("[inbox] scheduler pass failed: {error}");
            0
        }
    };
    if !failed {
        pass.finish();
    }
    Selection {
        rows: released + scheduled,
        policy_due: pass_deadline,
        due: next_due,
        failed,
        account_candidates,
    }
}

#[cfg(test)]
mod tests {
    use std::{
        num::NonZeroU64,
        sync::atomic::{AtomicI64, Ordering},
        time::Duration,
    };

    use cortexkit_role_agent_inbox::{
        post::{Attention, Content, Notice},
        read::ItemState,
    };
    use prefrontal_core_store::{
        inbox::{
            account_continuation,
            head_catalog::{
                HeadCatalogChange, HeadCatalogKind, HeadCatalogPolicyRecord, HeadCatalogRefusal,
                HeadCatalogRefusalProof, HeadCatalogScope, HeadCatalogState,
                HEAD_CATALOG_SNAPSHOT_VERSION,
            },
            DndLayerKey, InboxAttempt, InboxContext, InboxTarget, RUNNER_HEAD_ADAPTER,
        },
        runner_head::{RunnerHeadAccountWait, RunnerHeadBinding, RunnerHeadObservation},
        ScratchDir,
    };
    use serde_json::{json, Value};
    use tokio::sync::mpsc;

    use super::*;
    use crate::{
        inbox::{
            account_check::{
                test_support::{FakePoolReader, PoolRead},
                PoolCheck,
            },
            family_a::CoreTemplates,
            release::NoQuietHours,
            runner_wake::drive_targets,
            scheduler::{InboxAdapter, NoFamilyRules, SessionActivityObserver, TargetKind},
        },
        llm_runner_consumer::catalog_policy::{
            CatalogContinuationTexts, CatalogPolicy, CatalogTrust, CatalogTrustReader,
        },
        manager_runtime::ManagerRuntime,
    };

    const START: i64 = 100_000;
    const FUTURE: i64 = 200_000;

    struct Sender(mpsc::UnboundedSender<InboxAttempt>);

    impl InboxAdapter for Sender {
        fn wire_request(&self, attempt: &InboxAttempt, bytes: &[u8]) -> Value {
            crate::inbox::runner_head::send_request(
                &attempt.send_id,
                &String::from_utf8_lossy(bytes),
                attempt.address["harness"].as_str().unwrap(),
                &json!({"provider":"fictional-platform","model":"selected"}),
            )
        }

        fn send(&self, attempt: &InboxAttempt) {
            self.0.send(attempt.clone()).unwrap();
        }
    }

    struct Fixture {
        _dir: ScratchDir,
        store: Arc<AlfonsoCoreStore>,
        ctx: Arc<CoreContext>,
        inbox: Arc<InboxService>,
        tracker: Arc<SessionActivityTracker>,
        scheduler: Arc<InboxScheduler>,
        releases: Arc<ReleaseDriver>,
        clock: Arc<AtomicI64>,
        reads: mpsc::UnboundedReceiver<PoolRead>,
        sends: mpsc::UnboundedReceiver<InboxAttempt>,
    }

    impl Fixture {
        fn new(enabled: bool) -> Self {
            let dir = ScratchDir::new("inbox-account-gate");
            let path = dir.join("core.sqlite");
            let store = Arc::new(
                prefrontal_core_store::open_migrated_for_tests(
                    &prefrontal_core_store::dev_descriptor(
                        "inbox-account-gate",
                        path.to_string_lossy(),
                    ),
                )
                .unwrap(),
            );
            let runtime = ManagerRuntime::new_for_tests(
                Arc::clone(&store),
                dir.join("subc.json"),
                path,
                dir.path().to_path_buf(),
            );
            let (port, reads) = FakePoolReader::new();
            let clock = Arc::new(AtomicI64::new(START));
            let read_clock = Arc::clone(&clock);
            let inbox = if enabled {
                compose_with_reader(
                    Arc::clone(&runtime.core_ctx),
                    Some(Arc::new(port)),
                    Arc::new(move || read_clock.load(Ordering::SeqCst)),
                )
            } else {
                compose(Arc::clone(&runtime.core_ctx))
            };
            let tracker = Arc::clone(&runtime.core_ctx.session_activity);
            let observer = Arc::new(SessionActivityObserver::new(Arc::clone(&tracker)));
            let templates = Arc::new(CoreTemplates::new(Arc::clone(&store)));
            let (tx, sends) = mpsc::unbounded_channel();
            let adapter: Arc<dyn InboxAdapter> = Arc::new(Sender(tx));
            let scheduler = Arc::new(
                InboxScheduler::new(
                    Arc::clone(&store),
                    observer.clone(),
                    templates.clone(),
                    Arc::new(NoFamilyRules),
                )
                .with_adapter(
                    TargetKind::Head,
                    RUNNER_HEAD_ADAPTER,
                    Arc::clone(&adapter),
                ),
            );
            let releases = Arc::new(
                ReleaseDriver::new(
                    Arc::clone(&store),
                    observer,
                    templates,
                    Arc::new(NoQuietHours),
                )
                .with_adapter(RUNNER_HEAD_ADAPTER, adapter),
            );
            Self {
                _dir: dir,
                store,
                ctx: Arc::clone(&runtime.core_ctx),
                inbox,
                tracker,
                scheduler,
                releases,
                clock,
                reads,
                sends,
            }
        }

        /// Start again over the same store, with nothing left in memory.
        fn restart(&mut self) {
            let (port, reads) = FakePoolReader::new();
            let clock = Arc::clone(&self.clock);
            self.inbox = compose_with_reader(
                Arc::clone(&self.ctx),
                Some(Arc::new(port)),
                Arc::new(move || clock.load(Ordering::SeqCst)),
            );
            self.reads = reads;
        }

        /// Compose the withdrawn-catalog holds as production does. Tests move
        /// the holds themselves, so the trust reader is never asked.
        fn with_catalog_holds(mut self) -> Self {
            struct NeverRead;
            impl CatalogTrustReader for NeverRead {
                fn read(
                    &self,
                ) -> std::pin::Pin<Box<dyn std::future::Future<Output = CatalogTrust> + Send + '_>>
                {
                    panic!("the test moves the hold without a trust read")
                }
            }
            let policy = Arc::new(CatalogPolicy::with_clock(
                Arc::new(NeverRead),
                CatalogContinuationTexts::standard(),
                || START,
            ));
            self.scheduler = Arc::new(
                Arc::into_inner(self.scheduler)
                    .unwrap()
                    .with_head_catalog(Some(Arc::clone(&policy))),
            );
            self.releases = Arc::new(
                Arc::into_inner(self.releases)
                    .unwrap()
                    .with_head_catalog(Some(policy)),
            );
            self
        }

        fn bind(&self, agent: &str, harness: &str) -> RunnerHeadBinding {
            let session = format!("ses_gate:{agent}");
            self.store
                .register_inbox_test_head(agent, harness, &session)
                .unwrap();
            let binding = self.store.record_runner_head_plan(&RunnerHeadBinding {
                agent_id: agent.into(), runner_module: "fixture-runner".into(), harness: harness.into(),
                native_session: session, project_root: "/fixture".into(),
                model: json!({"provider":"fictional-platform","model":"selected"}),
                plan: crate::runtime_tests::others::inbox_runner_head_queue::builtin_head_plan(),
                plan_identity: "first-plan".into(), host_started_at_ms: None, adopted_at_ms: None,
            }, 1).unwrap();
            assert!(self
                .store
                .mark_runner_head_host_started(agent, &binding.plan_identity, 1)
                .unwrap());
            assert!(self
                .store
                .mark_runner_head_adopted(agent, &binding.plan_identity, 1)
                .unwrap());
            self.store.runner_head_binding(agent).unwrap().unwrap()
        }

        fn reserve(&self, binding: &RunnerHeadBinding, due: i64, old_model: &str) {
            self.reserve_before_reset(binding, due, old_model, None);
        }

        fn reserve_before_reset(
            &self,
            binding: &RunnerHeadBinding,
            due: i64,
            old_model: &str,
            reset: Option<i64>,
        ) {
            let target = InboxTarget::Head(binding.agent_id.clone());
            let epoch = self
                .store
                .inbox_target_residence(&target)
                .unwrap()
                .unwrap()
                .epoch;
            assert!(self
                .store
                .record_runner_head_observation(
                    binding,
                    &RunnerHeadObservation {
                        latest_started_run: Some("interrupted".into()),
                        last_account_wait_run: Some("interrupted".into()),
                        account_wait_ends: 1,
                        account_wait_continuation: Some(RunnerHeadAccountWait {
                            run_id: "interrupted".into(),
                            due_at_ms: due,
                            account_resets_at_ms: reset,
                            provider_code: "usage_limit".into(),
                            account_ref: None,
                            provider: Some("fictional-platform".into()),
                            model: Some(json!({"provider":"fictional-platform","model":old_model})),
                            native_session: Some(binding.native_session.clone()),
                            plan_identity: Some(binding.plan_identity.clone()),
                            residence_epoch: Some(epoch),
                            routing_block_seen: false,
                            supply_changed_at_ms: None,
                            outage: false,
                        }),
                        ..Default::default()
                    }
                )
                .unwrap());
        }

        fn post(&self, agent: &str, key: &str, family: &str, due: i64) -> String {
            let mut notice = Notice::new(
                key,
                Content::text(if family == account_continuation::FAMILY {
                    "Resume interrupted work"
                } else {
                    key
                }),
                Attention::Wake,
            );
            notice.deliver_after_ms = Some(due as u64);
            self.store
                .inbox_insert(
                    &InboxContext::core(family, Attention::Wake)
                        .with_source(json!({"run_id":"interrupted"}), false),
                    &InboxTarget::Head(agent.into()),
                    &notice,
                    &[],
                    2,
                )
                .unwrap()
                .unwrap()
                .item_id
                .unwrap()
        }

        fn continuation(&self, binding: &RunnerHeadBinding, due: i64) -> String {
            self.post(
                &binding.agent_id,
                &account_continuation::key(&binding.native_session, "interrupted"),
                account_continuation::FAMILY,
                due,
            )
        }

        fn advance(&self, now: i64) {
            self.clock.store(now, Ordering::SeqCst);
        }

        async fn pass(&self) -> Option<i64> {
            let (_, policy, next, failed, _) = run_pass_at(
                &self.store,
                self.inbox.scheduler_state(),
                &self.tracker,
                &self.scheduler,
                Arc::clone(&self.releases),
                &str::to_owned,
                || self.clock.load(Ordering::SeqCst),
                None,
            )
            .await;
            assert!(!failed);
            next.into_iter()
                .chain(policy.and_then(Result::unwrap))
                .min()
        }

        async fn read(&mut self) -> PoolRead {
            tokio::time::timeout(Duration::from_secs(3), self.reads.recv())
                .await
                .unwrap()
                .unwrap()
        }

        /// Answer the one read of a pass, and return when the head asks again.
        async fn answer(&mut self, answer: PoolCheck) -> Option<i64> {
            self.pass().await;
            self.read().await.reply.send(answer).unwrap();
            for _ in 0..3 {
                tokio::task::yield_now().await;
            }
            self.pass().await
        }

        async fn send(&mut self) -> InboxAttempt {
            tokio::time::timeout(Duration::from_secs(3), self.sends.recv())
                .await
                .unwrap()
                .unwrap()
        }

        fn assert_pending(&self, id: &str) {
            assert_eq!(
                self.store.inbox_get(id).unwrap().unwrap().state,
                ItemState::Pending
            );
        }

        fn refuse_account(&self, attempt: &InboxAttempt, deadline: i64, now: i64) {
            self.store
                .inbox_runner_head_account_refusal(
                    &attempt.attempt_id,
                    ("account_limit_exhausted", None),
                    deadline,
                    now,
                )
                .unwrap();
        }
    }

    #[tokio::test]
    async fn inbox_scheduler_clock_elapsed_during_receipt_arms_one_more_pass() {
        let mut f = Fixture::new(false);
        let head = f.bind("early-clock", "opencode2");
        assert!(f
            .store
            .record_runner_head_observation(
                &head,
                &RunnerHeadObservation {
                    busy: Some(true),
                    observed_at_ms: Some(START),
                    ..Default::default()
                }
            )
            .unwrap());
        let due = START + 10_000;
        f.post(&head.agent_id, "after receipt wait", "fixture_notice", due);
        let deferred = HashSet::from(["other-head".into()]);
        let (unblock, blocked) = tokio::sync::oneshot::channel();
        let receipt = async {
            blocked.await.unwrap();
            Ok(())
        };
        tokio::pin!(receipt);
        let (first, ()) = tokio::join!(biased;
            run_pass_at(&f.store, f.inbox.scheduler_state(), &f.tracker, &f.scheduler,
                Arc::clone(&f.releases), &str::to_owned, || f.clock.load(Ordering::SeqCst),
                Some((&deferred, receipt.as_mut()))),
            async {
                let early = f.inbox.scheduler_state().take_parking_metrics();
                assert_eq!((early.passes, early.visited()), (1, 1));
                f.advance(due + 1);
                unblock.send(()).unwrap();
            },
        );
        assert!(!first.3);
        assert!(first.4.is_ok());
        assert_eq!(first.0, 0);
        assert_eq!(
            first
                .2
                .into_iter()
                .chain(first.1.and_then(Result::unwrap))
                .min(),
            Some(due)
        );

        let next = f.pass().await;
        assert!(next.is_none_or(|at| at > due + 1));
        assert_eq!(f.send().await.target, InboxTarget::Head(head.agent_id));
        let next = f.pass().await;
        assert!(next.is_none_or(|at| at > due + 1));
        assert!(f.sends.try_recv().is_err());
    }

    #[tokio::test]
    async fn inbox_account_discovery_cost_for_33_heads() {
        let f = Fixture::new(true);
        let heads = (0..33)
            .map(|i| f.bind(&format!("account-head-{i:02}"), "opencode2"))
            .collect::<Vec<_>>();
        for head in &heads {
            f.post(&head.agent_id, "pending", "fixture_notice", FUTURE);
        }
        let measure = || {
            prefrontal_core_store::measure_pooled_reads_for_test(|| {
                f.inbox
                    .scheduler_state()
                    .schedule_account_checks(&f.store, &f.scheduler, &f.releases, &[], START)
                    .unwrap()
            })
        };
        let (none, no_wait) = measure();
        f.reserve(&heads[0], FUTURE, "selected");
        f.continuation(&heads[0], FUTURE);
        let (one, one_wait) = measure();
        eprintln!("inbox AccountGate::collect, 33 pending heads: no wait {no_wait:?}; one future wait {one_wait:?}");
        assert_eq!((none, one), (None, Some(FUTURE)));
        assert_eq!(no_wait.statements, 1 + 2 * 33);
        assert!(one_wait.statements > no_wait.statements);
    }

    #[tokio::test]
    async fn terminal_wait_holds_through_32_clock_intervals_and_shares_the_pair() {
        let mut f = Fixture::new(true);
        let a = f.bind("head-a", "opencode2");
        let b = f.bind("head-b", "opencode2");
        for binding in [&a, &b] {
            f.reserve(binding, START, "selected");
        }
        let ca = f.continuation(&a, START);
        let cb = f.continuation(&b, START);
        assert_eq!(f.continuation(&a, START), ca);
        let mut now = START;
        for interval in 0..32 {
            f.pass().await;
            let read = f.read().await;
            assert_eq!(
                (&*read.provider, &*read.model),
                ("fictional-platform", "selected")
            );
            assert!(f.reads.try_recv().is_err(), "one read for both heads");
            let (answer, delay) = match interval % 5 {
                0 => (
                    PoolCheck::Blocked {
                        retry_after_secs: NonZeroU64::new(7),
                    },
                    7_000,
                ),
                1 => (
                    PoolCheck::Blocked {
                        retry_after_secs: None,
                    },
                    900_000,
                ),
                2 => (PoolCheck::Unavailable, 5_000),
                3 => (PoolCheck::Unavailable, 10_000),
                _ => (PoolCheck::Unavailable, 20_000),
            };
            now += 45_000;
            f.advance(now);
            f.pass().await;
            assert!(
                f.reads.try_recv().is_err(),
                "no duplicate while the reader is pending"
            );
            read.reply.send(answer).unwrap();
            tokio::task::yield_now().await;
            assert_eq!(f.pass().await, Some(now + delay));
            f.advance(now + delay - 1);
            assert_eq!(f.pass().await, Some(now + delay));
            assert!(f.reads.try_recv().is_err());
            assert!(f.sends.try_recv().is_err());
            f.assert_pending(&ca);
            f.assert_pending(&cb);
            assert_eq!(
                f.store
                    .runner_head_observation("head-a")
                    .unwrap()
                    .account_wait_ends,
                1
            );
            now += delay;
            f.advance(now);
        }
        f.pass().await;
        f.read().await.reply.send(PoolCheck::NoProof).unwrap();
        let first = f.send().await;
        let second = f.send().await;
        assert_ne!(first.target, second.target);
        for attempt in [first, second] {
            assert!(String::from_utf8_lossy(attempt.bytes.as_deref().unwrap())
                .contains("Resume interrupted work"));
            assert_eq!(
                attempt.wire_request.as_ref().unwrap()["_core_inbox_delivery"],
                "q"
            );
        }
        f.advance(now + 900_001);
        f.pass().await;
        assert!(
            f.reads.try_recv().is_err(),
            "current in-flight continuations exclude another read"
        );
        assert!(f.sends.try_recv().is_err());
    }

    const RESET: i64 = START + 4 * 24 * 60 * 60_000;

    /// A head whose turn ended at a limit that lasts for four more days.
    fn far_reset() -> (Fixture, String) {
        let f = Fixture::new(true);
        let head = f.bind("head", "opencode2");
        f.reserve_before_reset(&head, START, "selected", Some(RESET));
        let continuation = f.continuation(&head, START);
        (f, continuation)
    }

    #[tokio::test]
    async fn an_answer_without_proof_starts_no_turn_before_the_reset() {
        let (mut f, continuation) = far_reset();
        for (now, next) in [
            (START, START + 900_000),
            (START + 900_000, START + 1_800_000),
            (RESET - 1_000, RESET),
        ] {
            f.advance(now);
            assert_eq!(f.answer(PoolCheck::NoProof).await, Some(next));
            assert!(f.sends.try_recv().is_err());
            f.assert_pending(&continuation);
        }
        f.advance(RESET);
        f.answer(PoolCheck::NoProof).await;
        f.send().await;
        assert!(f.sends.try_recv().is_err());
    }

    #[tokio::test]
    async fn the_confirmed_end_of_a_block_starts_one_turn_before_the_reset() {
        let blocked = || PoolCheck::Blocked {
            retry_after_secs: None,
        };
        let (mut f, continuation) = far_reset();
        let mut now = START;
        // The second block starts over, and a reader that can't answer changes nothing.
        for (answer, delay) in [
            (blocked(), 900_000),
            (PoolCheck::NoProof, 60_000),
            (blocked(), 900_000),
            (PoolCheck::NoProof, 60_000),
            (PoolCheck::Unavailable, 5_000),
        ] {
            f.advance(now);
            assert_eq!(f.answer(answer).await, Some(now + delay));
            assert!(f.sends.try_recv().is_err());
            f.assert_pending(&continuation);
            now += delay;
        }
        f.advance(now);
        f.answer(PoolCheck::NoProof).await;
        f.send().await;
        assert!(f.sends.try_recv().is_err());
    }

    /// A new sign-in can end a wait days before its time. Routing's notice has it checked at once,
    /// and after a block that Routing had proof of, one clear answer starts the turn.
    #[tokio::test]
    async fn routings_notice_of_a_changed_supply_ends_a_wait_with_one_clear_answer() {
        let mut f = Fixture::new(true);
        let head = f.bind("head", "opencode2");
        f.reserve(&head, RESET, "selected");
        let continuation = f.continuation(&head, RESET);
        f.pass().await;
        assert!(f.reads.try_recv().is_err(), "not before its time");

        // Routing never had proof of a block, so a clear answer says nothing yet.
        let in_memory = f.store.runner_head_observation("head").unwrap();
        let mut now = START + 10_000;
        f.advance(now);
        f.store.inbox_supply_changed(now).unwrap();
        f.answer(PoolCheck::NoProof).await;
        assert!(f.sends.try_recv().is_err());
        f.assert_pending(&continuation);
        // The head's subscription saves the reading it holds in memory, without the notice.
        assert!(f
            .store
            .record_runner_head_observation(
                &head,
                &RunnerHeadObservation {
                    cursor: Some(json!({"position": 1})),
                    ..in_memory
                },
            )
            .unwrap());

        now += 900_000;
        f.advance(now);
        f.answer(PoolCheck::Blocked {
            retry_after_secs: None,
        })
        .await;
        now += 10_000;
        f.advance(now);
        f.store.inbox_supply_changed(now).unwrap();
        f.answer(PoolCheck::NoProof).await;
        f.send().await;
        assert!(f.sends.try_recv().is_err());
    }

    /// "No proof" alone means "wait until the reset", so whoever forgets the block leaves the
    /// head asleep for days.
    #[tokio::test]
    async fn a_seen_block_outlasts_a_restart_and_a_replaced_plan() {
        for replace_plan in [false, true] {
            let (mut f, continuation) = far_reset();
            let mut head = f.store.runner_head_binding("head").unwrap().unwrap();
            let in_memory = f.store.runner_head_observation("head").unwrap();
            let blocked = PoolCheck::Blocked {
                retry_after_secs: None,
            };
            assert_eq!(f.answer(blocked).await, Some(START + 900_000));
            // The head's subscription saves the reading it holds in memory, which
            // knows nothing of the block.
            assert!(f
                .store
                .record_runner_head_observation(
                    &head,
                    &RunnerHeadObservation {
                        cursor: Some(json!({"position": 1})),
                        ..in_memory
                    },
                )
                .unwrap());

            if replace_plan {
                head.plan_identity = "second-plan".into();
                f.store.record_runner_head_plan(&head, START).unwrap();
                assert!(f
                    .store
                    .mark_runner_head_host_started("head", "second-plan", START)
                    .unwrap());
                assert!(f
                    .store
                    .mark_runner_head_adopted("head", "second-plan", START)
                    .unwrap());
            } else {
                f.restart();
            }

            let now = START + 900_000;
            f.advance(now);
            assert_eq!(
                f.answer(PoolCheck::NoProof).await,
                Some(now + 60_000),
                "replaced plan: {replace_plan}"
            );
            f.assert_pending(&continuation);
            f.advance(now + 60_000);
            f.answer(PoolCheck::NoProof).await;
            f.send().await;
            assert!(f.sends.try_recv().is_err());
        }
    }

    #[tokio::test]
    async fn unanswered_read_does_not_hold_an_unrelated_delivery_or_the_writer() {
        let mut f = Fixture::new(true);
        let held = f.bind("held", "opencode2");
        f.reserve(&held, START, "selected");
        let continuation = f.continuation(&held, START);
        f.pass().await;
        let unanswered = f.read().await;
        f.bind("clear", "opencode2");
        let peer = f.post("clear", "unrelated notice", "fixture_notice", 0);
        f.pass().await;
        assert_eq!(f.send().await.target, InboxTarget::Head("clear".into()));
        assert_eq!(
            f.store.inbox_get(&peer).unwrap().unwrap().state,
            ItemState::InFlight
        );
        f.assert_pending(&continuation);
        unanswered
            .reply
            .send(PoolCheck::Blocked {
                retry_after_secs: None,
            })
            .unwrap();
    }

    #[tokio::test]
    async fn a_catalog_hold_answers_before_routing_and_both_must_allow_the_send() {
        let mut f = Fixture::new(true).with_catalog_holds();
        let head = f.bind("held", "opencode2");
        let input = f.post("held", "held input", "fixture_notice", 0);
        f.pass().await;
        let refused = f.send().await;
        let wire: Value = serde_json::from_str(include_str!(
            "../../prefrontal-runners/test-vectors/runner-catalog-withdrawn.json"
        ))
        .unwrap();
        let policy = |revision: i64, state: HeadCatalogState| HeadCatalogPolicyRecord {
            hold_id: "input-hold".into(),
            revision,
            state,
            blocked_send_id: Some(refused.send_id.clone()),
            blocked_run_id: None,
            stopped_run_id: None,
            snapshot_version: HEAD_CATALOG_SNAPSHOT_VERSION,
            snapshot: Some(
                json!({"id":"input-hold","state":state,"revision":revision}).to_string(),
            ),
        };
        assert_eq!(
            f.store
                .inbox_head_catalog_refused(
                    &refused.attempt_id,
                    &HeadCatalogRefusal {
                        send_id: refused.send_id.clone(),
                        proof: HeadCatalogRefusalProof::Direct {
                            error: wire["refused_sends"][0].clone(),
                        },
                    },
                    None,
                    &policy(0, HeadCatalogState::Waiting),
                    false,
                    START,
                )
                .unwrap(),
            HeadCatalogChange::Applied
        );
        f.assert_pending(&input);
        f.reserve(&head, START, "selected");
        let restart = f.continuation(&head, START);

        f.pass().await;
        assert!(
            f.reads.try_recv().is_err(),
            "while the catalog is withdrawn, Routing isn't asked"
        );

        let scope = HeadCatalogScope::of_attempt(&refused).unwrap();
        let hold = || {
            f.store
                .inbox_head_catalog_hold(&scope, HeadCatalogKind::PendingInbox)
                .unwrap()
                .unwrap()
        };
        assert_eq!(
            f.store
                .inbox_head_catalog_apply_check(
                    &hold(),
                    &policy(1, HeadCatalogState::Released),
                    None,
                    START,
                )
                .unwrap(),
            HeadCatalogChange::Applied
        );
        f.pass().await;
        f.assert_pending(&input);
        f.assert_pending(&restart);
        f.read().await.reply.send(PoolCheck::NoProof).unwrap();
        let sent = f.send().await;
        let text = String::from_utf8_lossy(sent.bytes.as_deref().unwrap()).into_owned();
        assert!(text.contains("Resume interrupted work") && text.contains("held input"));
        let hold = f
            .store
            .inbox_head_catalog_hold(&scope, HeadCatalogKind::PendingInbox)
            .unwrap()
            .unwrap();
        assert_eq!(hold.claimed_attempt_id, Some(sent.attempt_id));
    }

    #[tokio::test]
    async fn composition_gates_immediate_wake_and_explicit_sleep_release_only_with_a_reader() {
        for enabled in [false, true] {
            let mut f = Fixture::new(enabled);
            assert_eq!(f.store.inbox_account_gate_enabled(), enabled);
            let a = f.bind("awake", "opencode2");
            f.reserve(&a, START, "selected");
            let continuation = f.continuation(&a, START);
            let immediate =
                drive_targets(&f.scheduler, &[InboxTarget::Head("awake".into())], START);
            assert_eq!(immediate.sent, usize::from(!enabled));
            if enabled {
                f.assert_pending(&continuation);
            } else {
                assert_eq!(f.send().await.target, InboxTarget::Head("awake".into()));
            }

            let b = f.bind("sleeping", "opencode2");
            let layer = DndLayerKey::UserAgent("sleeping".into());
            f.store.inbox_dnd_set(&layer, FUTURE, 1).unwrap().unwrap();
            f.reserve(&b, FUTURE, "previous");
            let switched = f.continuation(&b, FUTURE);
            let peer = f.post("sleeping", "release peer", "fixture_notice", 0);
            let later = f.post("sleeping", "later peer", "fixture_notice", FUTURE);
            f.store.inbox_dnd_clear(&layer, START).unwrap();
            let records = f.store.inbox_releases("sleeping").unwrap();
            assert_eq!(records.len(), 1);
            let expected = if enabled {
                vec![switched.clone(), peer]
            } else {
                vec![peer]
            };
            assert_eq!(records[0].members, expected);
            assert_eq!(
                f.store
                    .inbox_get(&later)
                    .unwrap()
                    .unwrap()
                    .notice
                    .deliver_after_ms,
                Some(FUTURE as u64)
            );
            f.pass().await;
            if enabled {
                assert!(f.sends.try_recv().is_err());
                f.read().await.reply.send(PoolCheck::NoProof).unwrap();
                let first = f.send().await;
                let second = f.send().await;
                let release = [first, second]
                    .into_iter()
                    .find(|attempt| attempt.target == InboxTarget::Head("sleeping".into()))
                    .unwrap();
                assert_eq!(
                    release.trigger,
                    prefrontal_core_store::inbox::ClaimTrigger::Release
                );
                assert!(String::from_utf8_lossy(release.bytes.as_deref().unwrap())
                    .contains("Resume interrupted work"));
            } else {
                assert_eq!(f.send().await.target, InboxTarget::Head("sleeping".into()));
                assert!(f.reads.try_recv().is_err());
            }
            f.assert_pending(&later);
        }
    }

    #[tokio::test]
    async fn reservation_blocks_peers_and_landed_continuation_is_not_replayed() {
        use prefrontal_core_store::inbox::ReceiptOutcome;

        let mut f = Fixture::new(true);
        let head = f.bind("head", "opencode2");
        f.reserve(&head, START, "selected");
        let future_peer = f.post("head", "future peer", "fixture_notice", START + 10_000);
        let peer = f.post("head", "already due peer", "fixture_notice", 0);
        f.pass().await;
        f.assert_pending(&peer);
        assert!(
            f.reads.try_recv().is_err(),
            "an unposted reservation does not justify a read"
        );
        assert!(f.sends.try_recv().is_err());

        let continuation = f.continuation(&head, START);
        f.pass().await;
        f.read().await.reply.send(PoolCheck::NoProof).unwrap();
        let first = f.send().await;
        let body = String::from_utf8_lossy(first.bytes.as_deref().unwrap());
        assert!(body.contains("Resume interrupted work"));
        assert!(!body.contains("future peer"));
        f.store
            .inbox_returned_send_receipt(
                &first.attempt_id,
                &ReceiptOutcome::Landed,
                START + 1,
                None,
            )
            .unwrap();
        assert_eq!(f.continuation(&head, START), continuation);
        assert_eq!(
            f.store.inbox_get(&continuation).unwrap().unwrap().state,
            ItemState::Landed
        );
        f.advance(START + 899_999);
        assert_eq!(f.pass().await, Some(START + 900_000));
        assert!(f.reads.try_recv().is_err());
        f.assert_pending(&future_peer);

        f.advance(START + 900_000);
        f.pass().await;
        f.read().await.reply.send(PoolCheck::NoProof).unwrap();
        let second = f.send().await;
        let text = String::from_utf8_lossy(second.bytes.as_deref().unwrap());
        assert!(text.contains("future peer"));
        assert!(!text.contains("Resume interrupted work"));
        assert_eq!(
            f.store
                .inbox_get(&continuation)
                .unwrap()
                .unwrap()
                .attempt_id,
            Some(first.attempt_id)
        );
    }

    #[tokio::test]
    async fn proven_refusal_without_interrupted_run_holds_release_and_preserves_people_input_clock()
    {
        use prefrontal_core_store::inbox::ClaimTrigger;

        let mut f = Fixture::new(true);
        let head = f.bind("head", "opencode2");
        let layer = DndLayerKey::UserAgent("head".into());
        f.store.inbox_dnd_set(&layer, FUTURE, 1).unwrap().unwrap();
        let original = f.post("head", "release notice", "fixture_notice", 0);
        f.store.inbox_dnd_clear(&layer, START).unwrap();
        f.pass().await;
        let initial = f.send().await;
        assert_eq!(initial.trigger, ClaimTrigger::Release);
        let refusal_due = START + 7_000;
        f.refuse_account(&initial, refusal_due, START + 1);
        f.assert_pending(&original);
        let target = InboxTarget::Head("head".into());
        f.store
            .inbox_record_user_message(
                "own-prompt",
                &head.native_session,
                &json!({"parts": [{"type":"text","text":"My queued question"}]}).to_string(),
                START + 2,
            )
            .unwrap();
        let user = f
            .store
            .inbox_core_item_by_source("user_message", "key", "own-prompt")
            .unwrap()
            .unwrap();
        assert!(f
            .scheduler
            .claim_target(&target, true, refusal_due - 1)
            .unwrap()
            .is_err());
        f.assert_pending(&user.item_id);
        assert!(f.reads.try_recv().is_err());

        f.advance(refusal_due);
        let user_claim = f
            .scheduler
            .claim_target(&target, true, refusal_due)
            .unwrap()
            .unwrap();
        assert_eq!(
            user_claim
                .claimed
                .items
                .iter()
                .map(|item| &item.item_id)
                .collect::<Vec<_>>(),
            vec![&user.item_id]
        );
        f.scheduler.deliver(user_claim, refusal_due).unwrap();
        assert_eq!(f.send().await.trigger, ClaimTrigger::UserInput);
        f.assert_pending(&original);
        assert!(f.reads.try_recv().is_err());

        f.advance(refusal_due + 60_000);
        f.pass().await;
        f.read().await.reply.send(PoolCheck::NoProof).unwrap();
        let release = f.send().await;
        assert_eq!(release.trigger, ClaimTrigger::Release);
        assert_eq!(
            f.store.inbox_get(&original).unwrap().unwrap().attempt_id,
            Some(release.attempt_id)
        );
        assert!(f
            .store
            .runner_head_observation("head")
            .unwrap()
            .account_wait_continuation
            .is_none());
    }

    /// Routing has no proof of a block for an API key, so every due check ends in a send.
    #[tokio::test]
    async fn refused_sends_on_a_key_without_credit_come_further_apart() {
        let mut f = Fixture::new(true);
        let head = f.bind("head", "opencode2");
        let item = f.post(&head.agent_id, "a room post", "fixture_notice", 0);
        f.pass().await;
        let mut attempt = f.send().await;
        let mut now = START;
        let mut pauses = Vec::new();
        while now < START + 3_600_000 {
            f.refuse_account(&attempt, now + 5_000, now);
            f.assert_pending(&item);
            let due = f.pass().await.expect("the next try is planned");
            pauses.push(due - now);
            now = due;
            f.advance(now);
            f.pass().await;
            f.read().await.reply.send(PoolCheck::NoProof).unwrap();
            attempt = f.send().await;
        }
        assert_eq!(pauses[..3], [5_000, 5_000, 5_000]);
        assert!(pauses.is_sorted(), "{pauses:?}");
        assert_eq!(pauses.last(), Some(&300_000));
        assert!(pauses.len() < 25, "{pauses:?}");
    }

    #[tokio::test]
    async fn unsent_retraction_rearms_from_read_return_and_pending_continuation_still_carries() {
        use prefrontal_core_store::inbox::{ReceiptOutcome, ReturnCause};

        let mut f = Fixture::new(true);
        let head = f.bind("head", "opencode2");
        f.reserve(&head, START, "selected");
        let continuation = f.continuation(&head, START);
        f.pass().await;
        let read = f.read().await;
        f.advance(START + 15_000);
        read.reply.send(PoolCheck::NoProof).unwrap();
        let attempt = f.send().await;
        f.store
            .inbox_returned_send_receipt(
                &attempt.attempt_id,
                &ReceiptOutcome::Unsent(ReturnCause::Unblocked),
                START + 16_000,
                None,
            )
            .unwrap();
        f.assert_pending(&continuation);
        f.advance(START + 19_999);
        assert_eq!(f.pass().await, Some(START + 20_000));
        assert!(f.reads.try_recv().is_err());
        assert!(f.sends.try_recv().is_err());
        f.advance(START + 20_000);
        f.pass().await;
        f.read().await.reply.send(PoolCheck::NoProof).unwrap();
        let retried = f.send().await;
        assert_ne!(retried.send_id, attempt.send_id);
        assert!(String::from_utf8_lossy(retried.bytes.as_deref().unwrap())
            .contains("Resume interrupted work"));
    }

    #[tokio::test]
    async fn committed_plan_switch_wakes_inbox_and_uses_the_new_routing_pair() {
        use prefrontal_core_store::background_pass::PassOwner;

        let mut f = Fixture::new(true);
        let mut head = f.bind("head", "opencode2");
        f.reserve(&head, FUTURE, "selected");
        let continuation = f.continuation(&head, FUTURE);
        let peer = f.post("head", "own later clock", "fixture_notice", FUTURE);
        assert_eq!(f.pass().await, Some(FUTURE));
        assert!(f.reads.try_recv().is_err());

        let weak = Arc::downgrade(&f.store);
        let (woke, mut wakes) = mpsc::unbounded_channel();
        f.store.background_pass_set_waker(
            PassOwner::Inbox,
            Arc::new(move || {
                let Some(store) = weak.upgrade() else { return };
                let plan = store
                    .runner_head_binding("head")
                    .unwrap()
                    .unwrap()
                    .plan_identity;
                let _ = woke.send(plan);
            }),
        );
        head.plan_identity = "second-plan".into();
        head.model = json!({"provider":"fictional-platform","model":"new-selection"});
        f.store.record_runner_head_plan(&head, START).unwrap();
        assert_eq!(
            wakes.try_recv().unwrap(),
            "second-plan",
            "wake must see the committed plan"
        );
        assert!(f
            .store
            .mark_runner_head_host_started("head", "second-plan", START)
            .unwrap());
        assert!(f
            .store
            .mark_runner_head_adopted("head", "second-plan", START)
            .unwrap());
        f.pass().await;
        let read = f.read().await;
        assert_eq!(read.model, "new-selection");
        read.reply
            .send(PoolCheck::Blocked {
                retry_after_secs: NonZeroU64::new(4),
            })
            .unwrap();
        tokio::task::yield_now().await;
        assert_eq!(f.pass().await, Some(START + 4_000));
        f.assert_pending(&continuation);
        f.assert_pending(&peer);

        f.advance(START + 4_000);
        f.pass().await;
        f.read().await.reply.send(PoolCheck::NoProof).unwrap();
        let resumed = f.send().await;
        let body = String::from_utf8_lossy(resumed.bytes.as_deref().unwrap());
        assert!(body.contains("Resume interrupted work"));
        assert!(!body.contains("own later clock"));
        assert_eq!(
            f.store
                .inbox_get(&peer)
                .unwrap()
                .unwrap()
                .notice
                .deliver_after_ms,
            Some(FUTURE as u64)
        );
    }

    #[tokio::test]
    async fn malformed_authoritative_selection_keeps_wait_and_refusal_without_a_fallback_query() {
        for (harness, terminal, model) in [
            ("opencode2", true, Value::Null),
            ("broca", false, json!("not a model")),
        ] {
            let mut f = Fixture::new(true);
            let head = f.bind("head", harness);
            let id = if terminal {
                f.reserve(&head, START, "selected");
                f.continuation(&head, START)
            } else {
                let id = f.post("head", "peer", "fixture_notice", 0);
                f.pass().await;
                let attempt = f.send().await;
                f.refuse_account(&attempt, START + 1, START);
                f.advance(START + 1);
                id
            };
            // Fixture only: write a legacy or malformed binding without going
            // through the typed planner, which can reject bad inputs upstream.
            rusqlite::Connection::open(f._dir.join("core.sqlite")).unwrap().execute(
                "UPDATE runner_head_binding SET plan_json=json_set(plan_json,'$.model',json(?1)) WHERE agent_id='head'",
                [model.to_string()],
            ).unwrap();
            f.pass().await;
            tokio::task::yield_now().await;
            assert_eq!(f.pass().await, Some(f.clock.load(Ordering::SeqCst) + 5_000));
            assert!(
                f.reads.try_recv().is_err(),
                "the start-time fallback must not be queried"
            );
            assert!(f.sends.try_recv().is_err());
            f.assert_pending(&id);
        }
    }

    #[tokio::test]
    async fn sleep_checks_only_for_due_exempt_items_and_keeps_the_continuation_pending() {
        use prefrontal_core_store::inbox::MoveHoldOwner;

        for (family, exempt) in [("user_answer", true), ("ask_wake", false)] {
            let mut f = Fixture::new(true);
            let head = f.bind("head", "opencode2");
            let (layer, until) = if exempt {
                (DndLayerKey::UserAgent("head".into()), None)
            } else {
                (DndLayerKey::AgentSelf("head".into()), Some(1 + 3_600_000))
            };
            f.store
                .inbox_dnd_set_for(&layer, until, 1, MoveHoldOwner::Person)
                .unwrap()
                .unwrap();
            f.reserve(&head, START, "selected");
            let continuation = f.continuation(&head, START);
            let ordinary = f.post("head", "ordinary waiting notice", "fixture_notice", 0);
            f.pass().await;
            tokio::task::yield_now().await;
            assert!(
                f.reads.try_recv().is_err(),
                "Sleep offers no read for ordinary items"
            );
            assert!(f.sends.try_recv().is_err());

            let target = InboxTarget::Head("head".into());
            let body = format!("fixture {family} body");
            let id = f
                .store
                .inbox_insert(
                    &InboxContext::core(family, Attention::Wake).with_source(json!({}), exempt),
                    &target,
                    &Notice::new(family, Content::text(body.clone()), Attention::Wake),
                    &[],
                    2,
                )
                .unwrap()
                .unwrap()
                .item_id
                .unwrap();
            assert!(f
                .store
                .inbox_get(&id)
                .unwrap()
                .unwrap()
                .passes_dnd(prefrontal_core_store::inbox::DndHold::AgentSelf));
            f.pass().await;
            f.read()
                .await
                .reply
                .send(PoolCheck::Blocked {
                    retry_after_secs: NonZeroU64::new(4),
                })
                .unwrap();
            tokio::task::yield_now().await;
            assert_eq!(f.pass().await, Some(START + 4_000));
            assert!(f.sends.try_recv().is_err());
            f.assert_pending(&id);
            f.advance(START + 3_999);
            f.pass().await;
            assert!(f.reads.try_recv().is_err());

            f.advance(START + 4_000);
            f.pass().await;
            f.read().await.reply.send(PoolCheck::NoProof).unwrap();
            let attempt = f.send().await;
            let payload = String::from_utf8_lossy(attempt.bytes.as_deref().unwrap());
            assert!(payload.contains(body.as_str()));
            assert!(!payload.contains("Resume interrupted work"));
            assert!(!payload.contains("ordinary waiting notice"));
            assert!(f.sends.try_recv().is_err());
            assert_eq!(
                f.store
                    .inbox_get(&id)
                    .unwrap()
                    .unwrap()
                    .attempt_id
                    .as_deref(),
                Some(attempt.attempt_id.as_str())
            );
            f.assert_pending(&ordinary);
            f.assert_pending(&continuation);
        }
    }

    #[tokio::test]
    async fn a_calls_words_wait_for_a_full_account_and_arrive_once_there_is_room() {
        use prefrontal_core_store::inbox::{voice_call, ReceiptOutcome};

        let mut f = Fixture::new(true);
        f.bind("head", "opencode2");
        rusqlite::Connection::open(f._dir.join("core.sqlite"))
            .unwrap()
            .execute(
                "INSERT INTO head_reader_lease(agent_id,reader_module,app_route,granted_at,expires_at,
                    ended_at,end_reason,runner_module,native_session,residence_epoch,purpose,call_id)
                 VALUES('head','example-voice','phone',1,2,2,'ended','fixture-runner','ses_gate:head',1,
                    'voice_front','call')",
                [],
            )
            .unwrap();
        let params = json!({"agent_id":"head", "call_id":"call", "send_id":"send",
            "text":"You: Did it work?", "said_at_ms":2});
        crate::inbox::voice_call::deliver(&f.store, "example-voice", &params, 2).unwrap();
        let waiting = f
            .store
            .inbox_pending_items(&InboxTarget::Head("head".into()))
            .unwrap();
        assert_eq!(waiting.len(), 1);
        assert_eq!(waiting[0].family, voice_call::FAMILY);
        let call = &waiting[0].item_id;

        f.pass().await;
        let refused = f.send().await;
        f.refuse_account(&refused, START + 7_000, START);
        f.assert_pending(call);
        f.pass().await;
        assert!(f.sends.try_recv().is_err());

        f.advance(START + 7_000);
        let next = f
            .answer(PoolCheck::Blocked {
                retry_after_secs: NonZeroU64::new(4),
            })
            .await;
        assert_eq!(next, Some(START + 11_000));
        assert!(f.sends.try_recv().is_err());
        f.assert_pending(call);

        f.advance(START + 11_000);
        f.pass().await;
        f.read().await.reply.send(PoolCheck::NoProof).unwrap();
        let sent = f.send().await;
        assert!(
            String::from_utf8_lossy(sent.bytes.as_deref().unwrap()).contains("You: Did it work?")
        );
        f.store
            .inbox_returned_send_receipt(
                &sent.attempt_id,
                &ReceiptOutcome::Landed,
                START + 11_001,
                None,
            )
            .unwrap();
        f.advance(START + 2_000_000);
        f.pass().await;
        assert!(f.sends.try_recv().is_err(), "the words arrive once");
        assert_eq!(
            f.store.inbox_get(call).unwrap().unwrap().state,
            ItemState::Landed
        );
    }

    #[tokio::test]
    async fn model_less_refusal_keeps_existing_item_retry_and_does_not_query_on_another_wake() {
        let mut f = Fixture::new(true);
        f.bind("head", "pi");
        let original = f.post("head", "original notice", "fixture_notice", 0);
        f.pass().await;
        let first = f.send().await;
        assert!(first.wire_request.as_ref().unwrap().get("model").is_none());
        f.refuse_account(&first, START + 7_000, START);
        f.assert_pending(&original);
        let another = f.post("head", "unrelated wake", "fixture_notice", 0);
        f.advance(START + 1);
        f.pass().await;
        let second = f.send().await;
        let body = String::from_utf8_lossy(second.bytes.as_deref().unwrap());
        assert!(body.contains("unrelated wake"));
        assert!(!body.contains("original notice"));
        f.assert_pending(&original);
        assert_eq!(
            f.store.inbox_get(&another).unwrap().unwrap().state,
            ItemState::InFlight
        );
        assert!(f.reads.try_recv().is_err());
    }
}

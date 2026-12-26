use super::*;
use crate::inbox::account_check::{AccountPoolReader, PoolCheck};
use crate::inbox::runner_head::head_catalog_record;
use crate::llm_runner_consumer::{
    catalog_policy::{
        CatalogContinuationTexts, CatalogHold, CatalogSend, CatalogTrust, CatalogTrustReader,
    },
    LlmRunnerSendReply, RunStatusEnvelope,
};
use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};
use prefrontal_core_store::inbox::{
    account_continuation,
    head_catalog::{
        HeadCatalogChange, HeadCatalogHold, HeadCatalogKind, HeadCatalogRefusal,
        HeadCatalogRefusalProof, HeadCatalogScope,
    },
    ActivityObservation, BytesCommit, ClaimReply, ClaimTrigger, InboxClaim, InboxContext,
    InboxTarget, RenderedMember,
};
use prefrontal_core_store::runner_head::{
    RunnerHeadAccountWait, RunnerHeadBinding, RunnerHeadObservation,
};
use prefrontal_core_store::{
    dev_descriptor, open_migrated_for_tests, AlfonsoCoreStore, ScratchDir,
};
use serde_json::json;
use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Default)]
struct Reads {
    trust: AtomicUsize,
    routing: AtomicUsize,
}

impl CatalogTrustReader for Reads {
    fn read(
        &self,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = CatalogTrust> + Send + '_>> {
        Box::pin(async {
            self.trust.fetch_add(1, Ordering::SeqCst);
            CatalogTrust::Unavailable
        })
    }
}

#[async_trait::async_trait]
impl AccountPoolReader for Reads {
    async fn check(&self, _: &str, _: &str) -> PoolCheck {
        self.routing.fetch_add(1, Ordering::SeqCst);
        PoolCheck::NoProof
    }
}

fn waiting_input(
    store: &AlfonsoCoreStore,
    scope: &HeadCatalogScope,
    policy: &CatalogPolicy,
    now: i64,
) -> CatalogHold {
    let target = InboxTarget::Head(scope.agent_id.clone());
    let item = store
        .inbox_insert(
            &InboxContext::core("fixture_notice", Attention::Wake),
            &target,
            &Notice::new(
                "first-input",
                Content::text("Fixture input"),
                Attention::Wake,
            ),
            &[],
            now,
        )
        .unwrap()
        .unwrap()
        .item_id
        .unwrap();
    let ClaimReply::Claimed(claim) = store
        .inbox_claim(&InboxClaim {
            target,
            candidate_ids: vec![item.clone()],
            trigger: ClaimTrigger::UserInput,
            expected_residence_epoch: scope.residence_epoch,
            observation: ActivityObservation {
                boot_id: "catalog-due".into(),
                sequence: 1,
                idle: true,
                capabilities: json!({}),
            },
            ride_only_ids: vec![],
            now_ms: now,
        })
        .unwrap()
    else {
        panic!("expected the initial inbox claim")
    };
    let send = CatalogSend {
        session_id: scope.native_session.clone(),
        send_id: claim.attempt.send_id,
        submission_id: None,
        run_id: None,
    };
    let attempt = claim.attempt.attempt_id;
    store
        .inbox_commit_bytes(&BytesCommit {
            attempt_id: attempt.clone(),
            members: vec![RenderedMember {
                item_id: item,
                kept: true,
                render_failed: false,
                counted_only: false,
            }],
            bytes_hash: "catalog-due".into(),
            bytes: b"fixture-body".to_vec(),
            wire_request: json!({"send_id":send.send_id}),
            named_unconfirmed: vec![],
            ride_only_ids: vec![],
            now_ms: now,
        })
        .unwrap();
    assert!(store.inbox_mark_sending(&attempt, now).unwrap());
    let error = subc_protocol::ErrorBody::new("catalog_withdrawn", "fixture refusal");
    let hold = CatalogHold::new(
        "pending-input".into(),
        policy.direct_session_send_error(&send, &error).unwrap(),
        now,
    );
    assert_eq!(
        store
            .inbox_head_catalog_refused(
                &attempt,
                &HeadCatalogRefusal {
                    send_id: send.send_id,
                    proof: HeadCatalogRefusalProof::Direct {
                        error: json!({"code":error.code})
                    },
                },
                None,
                &head_catalog_record(&hold),
                false,
                now
            )
            .unwrap(),
        HeadCatalogChange::Applied
    );
    hold
}

fn waiting_stop(
    store: &AlfonsoCoreStore,
    scope: &HeadCatalogScope,
    policy: &CatalogPolicy,
    now: i64,
) -> CatalogHold {
    let send = CatalogSend {
        session_id: scope.native_session.clone(),
        send_id: "stopped-send".into(),
        submission_id: None,
        run_id: Some("stopped-run".into()),
    };
    let reply: LlmRunnerSendReply =
        serde_json::from_value(json!({"state":"finished","run_id":"stopped-run",
        "delivered":{"as":"turn","ref":"stopped-run"}}))
        .unwrap();
    let status: RunStatusEnvelope = serde_json::from_value(json!({"state":"error",
        "error":{"class":"transient","provider_code":"catalog_withdrawn"}, "awaits":{"party":"caller","since_ms":0}})).unwrap();
    let run = policy
        .full_run_status(&scope.native_session, "stopped-run", &status)
        .unwrap();
    let hold = CatalogHold::new(
        "stopped-turn".into(),
        policy.stopped_turn(&send, &send, &reply, &run).unwrap(),
        now,
    );
    assert_eq!(
        store
            .inbox_head_catalog_record_stop(
                &HeadCatalogHold {
                    scope: scope.clone(),
                    kind: HeadCatalogKind::StoppedTurn,
                    policy: head_catalog_record(&hold),
                    triggering_attempt_id: None,
                    triggering_run_id: send.run_id,
                    claimed_attempt_id: None,
                    claimed_send_id: None,
                    continuation_item_id: None,
                    created_at_ms: now,
                    updated_at_ms: now,
                },
                None
            )
            .unwrap(),
        HeadCatalogChange::Applied
    );
    hold
}

#[tokio::test]
async fn inbox_pass_schedules_the_next_catalog_check_without_reading_before_it() {
    for kind in [HeadCatalogKind::PendingInbox, HeadCatalogKind::StoppedTurn] {
        let dir = ScratchDir::new("catalog-due-pass");
        let path = dir.join("core.sqlite");
        let store = Arc::new(
            open_migrated_for_tests(&dev_descriptor("catalog-due-pass", path.to_string_lossy()))
                .unwrap(),
        );
        let now = now_ms();
        let reads = Arc::new(Reads::default());
        let policy = Arc::new(CatalogPolicy::with_clock(
            reads.clone(),
            CatalogContinuationTexts::standard(),
            move || now,
        ));
        let runtime = Arc::new(
            ManagerRuntime::new_for_tests(
                store.clone(),
                dir.join("absent-subc.json"),
                path,
                dir.path().to_owned(),
            )
            .with_catalog_policy(policy.clone()),
        );
        let binding = RunnerHeadBinding {
            agent_id: "catalog-due-head".into(),
            runner_module: "fixture-runner".into(),
            harness: "opencode".into(),
            native_session: "ses_catalog_due".into(),
            project_root: dir.path().to_string_lossy().into_owned(),
            model: json!({"provider":"fixture-provider","model":"selected"}),
            plan: json!({}),
            plan_identity: "fixture-plan".into(),
            host_started_at_ms: None,
            adopted_at_ms: None,
        };
        store
            .register_inbox_test_head(&binding.agent_id, &binding.harness, &binding.native_session)
            .unwrap();
        store.record_runner_head_plan(&binding, now).unwrap();
        store
            .mark_runner_head_adopted(&binding.agent_id, &binding.plan_identity, now)
            .unwrap();
        let binding = store
            .runner_head_binding(&binding.agent_id)
            .unwrap()
            .unwrap();
        let target = InboxTarget::Head(binding.agent_id.clone());
        let scope = HeadCatalogScope {
            agent_id: binding.agent_id.clone(),
            runner_module: binding.runner_module.clone(),
            native_session: binding.native_session.clone(),
            residence_epoch: store
                .inbox_target_residence(&target)
                .unwrap()
                .unwrap()
                .epoch,
        };
        runtime.inbox.scheduler_state().configure_account_gate(
            &store,
            Some(reads.clone()),
            Arc::new(move || now),
        );
        assert!(runtime.recover_inbox_on_boot());
        let hold = match kind {
            HeadCatalogKind::PendingInbox => waiting_input(&store, &scope, &policy, now),
            HeadCatalogKind::StoppedTurn => waiting_stop(&store, &scope, &policy, now),
        };
        // A quota continuation is already due. The catalog gate must keep it
        // from starting a Routing check while that head is still held.
        store
            .record_runner_head_observation(
                &binding,
                &RunnerHeadObservation {
                    busy: Some(false),
                    observed_at_ms: Some(now),
                    latest_started_run: Some("account-wait".into()),
                    last_account_wait_run: Some("account-wait".into()),
                    account_wait_ends: 1,
                    account_wait_continuation: Some(RunnerHeadAccountWait {
                        run_id: "account-wait".into(),
                        due_at_ms: now,
                        account_resets_at_ms: None,
                        provider_code: "usage_limit".into(),
                        account_ref: None,
                        provider: Some("fixture-provider".into()),
                        model: Some(json!({"provider":"fixture-provider","model":"selected"})),
                        native_session: Some(scope.native_session.clone()),
                        plan_identity: Some(binding.plan_identity.clone()),
                        residence_epoch: Some(scope.residence_epoch),
                        routing_block_seen: false,
                        supply_changed_at_ms: None,
                        outage: false,
                    }),
                    ..Default::default()
                },
            )
            .unwrap();
        runtime.observe_runner_head_activity(&binding.native_session, false, now);
        let quota = store
            .inbox_insert(
                &InboxContext::core(account_continuation::FAMILY, Attention::Wake),
                &target,
                &Notice::new(
                    "quota-check",
                    Content::text("Fixture quota continuation"),
                    Attention::Wake,
                ),
                &[],
                now,
            )
            .unwrap()
            .unwrap();
        assert!(
            quota.item_id.is_some(),
            "the due quota continuation was inserted"
        );
        let (rows, due, failed) = runtime.run_inbox_scheduler_pass_checked().await;
        assert!(!failed, "{kind:?}");
        assert_eq!(rows, 0, "{kind:?}");
        assert_eq!(
            due,
            hold.next_check_at_ms(),
            "the pass must return the {kind:?} trust deadline"
        );
        assert_eq!(reads.trust.load(Ordering::SeqCst), 0);
        assert_eq!(reads.routing.load(Ordering::SeqCst), 0);
    }
}

/// The event says only that trust changed. Held work must hear of it even when
/// the refresh of the cost estimates fails, as it does here without a daemon.
#[tokio::test]
async fn a_catalog_trust_event_wakes_held_work() {
    use crate::bus::event_readers::EventReader;

    let dir = ScratchDir::new("catalog-trust-event");
    let path = dir.join("core.sqlite");
    let store = Arc::new(
        open_migrated_for_tests(&dev_descriptor(
            "catalog-trust-event",
            path.to_string_lossy(),
        ))
        .unwrap(),
    );
    let policy = Arc::new(CatalogPolicy::new(
        Arc::new(Reads::default()),
        CatalogContinuationTexts::standard(),
    ));
    let runtime = ManagerRuntime::new_for_tests(
        store,
        dir.join("absent-subc.json"),
        path,
        dir.path().to_owned(),
    )
    .with_catalog_policy(policy.clone());
    let hints = policy.subscribe_hints();
    assert!(hints.borrow().is_none());
    let _ = runtime.catalog_changed().await;
    assert!(hints.borrow().is_some());
}

use crate::clock::now_ms;
use crate::flow_reconcile::tests::{set_residence, sweep_templates_at, Fixture};
use crate::flow_reconcile::*;
use prefrontal_core_store::flow_package::PackageApprovalState;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

#[derive(Default)]
struct ActivityCapture(Mutex<Vec<Value>>);

#[async_trait::async_trait]
impl crate::activity_ledger::ActivitySender for ActivityCapture {
    async fn send(
        &self,
        request: subc_client_rs::ActivityRecordRequest,
    ) -> Result<(), crate::activity_ledger::ActivityError> {
        self.0
            .lock()
            .unwrap()
            .push(serde_json::to_value(request).unwrap());
        Ok(())
    }
}

#[tokio::test]
async fn package_install_and_upgrade_events_follow_instance_commits() {
    let fixture = Fixture::new();
    let ledger = crate::activity_ledger::ActivityLedger::default();
    let capture = Arc::new(ActivityCapture::default());
    ledger.start(
        &[crate::activity_ledger::CAPABILITY.into()],
        capture.clone(),
    );
    ledger.observe_store(&fixture.r.store);
    let agent = fixture.agent("activity-package", Some(1), true);
    fixture.installed(&agent).await;
    fixture.activate(&agent, Some(2));
    fixture.installed(&agent).await;
    tokio::task::yield_now().await;

    let events = capture.0.lock().unwrap();
    let installs = events
        .iter()
        .filter(|event| event["kind"] == prefrontal_core::module_name!(".package_installed"))
        .collect::<Vec<_>>();
    let upgrades = events
        .iter()
        .filter(|event| event["kind"] == prefrontal_core::module_name!(".package_upgraded"))
        .collect::<Vec<_>>();
    assert_eq!(installs.len(), 1);
    assert_eq!(installs[0]["details"]["agent_id"], agent);
    assert_eq!(upgrades.len(), 1);
    assert_eq!(upgrades[0]["details"]["previous_version"], 1);
    assert_eq!(upgrades[0]["details"]["agent_id"], agent);
    ledger.stop();
}

#[tokio::test]
async fn approval_trigger_reaches_declared_pinned_confirmed_and_admitted_agents() {
    let mut f = Fixture::new();
    let pinned = f.agent("pinned", Some(1), true);
    f.installed(&pinned).await;
    let admitted = f.agent("admitted", Some(1), true);
    f.reconcile(&admitted).await;
    f.activate(&admitted, Some(2));
    f.declare_unapproved(&admitted).await;
    f.approve(2);
    f.reconcile(&admitted).await;
    // An upgrade can leave a version Prefrontal admitted before Basal took over.
    let admitted_flow = f.row(&admitted).flow_id;
    f.r.store.with_board_write_for_test(|conn| conn.execute(
        "INSERT INTO flow_instance_admitted_version(flow_id,package,version) VALUES(?1,'dark-wake',1)",
        [&admitted_flow],
    )).unwrap();
    f.activate(&pinned, Some(2));
    // Nothing sets a pin any more, but an older store can still hold one.
    let pinned_flow = f.row(&pinned).flow_id;
    f.r.store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE flow_instance SET pin_version=1 WHERE flow_id=?1",
                [&pinned_flow],
            )
        })
        .unwrap();
    f.reconcile(&pinned).await;
    let confirmed = f.agent("confirmed", Some(1), true);
    f.reconcile(&confirmed).await;
    f.basal.set_package_pending("dark-wake", 3, true);
    f.activate(&confirmed, Some(3));
    f.reconcile(&confirmed).await;
    let declared = f.agent("declared", Some(1), true); // no instance row yet
    f.r = FlowReconciler::new(
        f.r.store.clone(),
        f.r.basal.clone(),
        Arc::new(FixedFlowCatalog::basal_approvals()),
    );
    let previous = Mutex::new(BTreeMap::new());
    crate::flow_service::discover_approval_changes(&f.r.store, &previous).unwrap();
    f.r.store
        .set_flow_package_approval("dark-wake", 1, PackageApprovalState::Revoked, now_ms())
        .unwrap();
    f.basal.set_package_pending("dark-wake", 1, true);
    let changed = crate::flow_service::discover_approval_changes(&f.r.store, &previous).unwrap();
    assert_eq!(changed, vec![("dark-wake".to_owned(), 1)]);
    for (package, version) in changed {
        approval_changed(&f.r, &package, version).unwrap();
    }
    f.idle().await;
    assert_eq!(
        f.r.agents
            .lock()
            .unwrap()
            .keys()
            .cloned()
            .collect::<BTreeSet<_>>(),
        BTreeSet::from([
            declared.clone(),
            pinned.clone(),
            confirmed.clone(),
            admitted.clone()
        ])
    );
    assert_eq!(f.row(&pinned).confirmed_version, Some(1));
    assert_eq!(f.row(&confirmed).confirmed_version, Some(1));
    assert_eq!(f.row(&admitted).confirmed_version, Some(2));
    assert_eq!(f.row(&admitted).admitted_versions, vec![1]);
    assert_eq!(f.row(&declared).confirmed_version, None);
    let id = f.row(&admitted).flow_id;
    assert!(f
        .r
        .store
        .approved_instance_identity_for_test(&id, 1)
        .unwrap()
        .is_none());
    assert!(f
        .r
        .store
        .approved_instance_identity_for_test(&id, 2)
        .unwrap()
        .is_some());
}

#[tokio::test]
async fn swe_head_rollout_retires_confirmed_replacements_without_waiting_for_plan_activation() {
    use crate::flow_package_resolve::embedded_swe_head_test_layer;
    use prefrontal_core_store::catalog_flow::{ListedFlow, Need};
    use prefrontal_core_store::catalog_reconcile::{RolloutSweHead, SweHeadRolloutOutcome};

    let f = Fixture::new();
    let agent = f.agent("rollout", None, true);
    set_residence(&f, &agent, "held_here", 1);
    let store = &f.r.store;
    store
        .set_agent_persona_ref(&agent, Some("swe-head"), now_ms())
        .unwrap();
    // The rollout starts with a stored legacy revision, not an installed
    // catalog persona. Keep both embedded flow references in that revision.
    let pins = [("board-tidy", 9), ("docs-proposals", 3)];
    for (package, version) in pins {
        f.register_embedded(package, version);
        f.approve_package(package, version);
    }
    f.activate_flows_with_layers(
        &agent,
        vec![
            json!({"package":"board-tidy","version":9,"winning_tier":"registry"}),
            json!({"package":"docs-proposals","version":3,"winning_tier":"registry",
                "instance":{"params":{"project_id":"$project_id"}}}),
        ],
        vec![embedded_swe_head_test_layer()],
    );
    let now = now_ms();
    let (fixture, head) = (&f, agent.as_str());
    let settle = move |at: i64| async move {
        // The fake Basal timestamps new template instances from its clock.
        fixture
            .basal
            .template_now
            .store(at, std::sync::atomic::Ordering::SeqCst);
        fixture.reconcile(head).await;
        sweep_templates_at(fixture, at).await;
        fixture.idle().await;
    };
    settle(now).await;
    assert!(f
        .basal
        .instance("board-tidy", &agent)
        .is_some_and(|(_, removed)| !removed));
    let binding = store
        .persona_flow_bindings(&agent)
        .unwrap()
        .into_iter()
        .find(|row| row.package == "docs-proposals")
        .unwrap();
    assert!(binding.owned && binding.expires_at_ms > now + 2);

    let expected = store.catalog_plan_inputs(&agent).unwrap();
    let incoming = [
        "@cortexkit/flow-board-tidy",
        "@cortexkit/flow-docs-proposals",
    ]
    .map(|package| ListedFlow {
        package: package.into(),
        need: Need::Mandatory,
    });
    let change = RolloutSweHead {
        agent_id: &agent,
        expected: &expected,
        fallback_persona: "swe-head",
        incarnation: "catalog-pin",
        version: "1.2.1",
        incoming_flows: &incoming,
        template_flows: &[],
        item_renames: &[],
        projection_version: store.catalog_projection_version().1,
        now,
    };
    let SweHeadRolloutOutcome::Done(staged) = store.stage_swe_head_rollout(&change).unwrap() else {
        panic!("expected a stage")
    };
    let covered: Vec<_> = staged.into_iter().map(|flow| (flow, Some(1))).collect();
    let board = install_board_reader(&agent, "board-tidy");
    let catalog = install_board_reader(&agent, "cortexkit--flow-board-tidy");
    assert_eq!(
        store
            .rollout_swe_head_persona(&change, &covered[..1])
            .unwrap(),
        SweHeadRolloutOutcome::Refused("rollout_flows_changed")
    );
    assert!(store.agent_configuration(&agent).unwrap().is_none());
    settle(now + 1).await;
    assert!(f.calls("flow.instance.remove").is_empty());
    assert!(f.calls("flow.instance.end").is_empty());
    let (revocations, _delivery) = crate::flow_approvals::fixture::ready_cache().await;
    let holder = Arc::new(crate::status_line::StatusLineHolder::default());
    let read = |stamp| {
        crate::flow_sinks::dispatch_live_with_revocations(
            store,
            &holder,
            &crate::projects_consumer::DisabledProjectsConsumer,
            Some("reserved:basal"),
            crate::flow_sinks::BOARD_READ_OP,
            json!({"agent":agent,"audience":{"agents":[agent]},"stamp":{"agent_id":agent}}),
            now.try_into().unwrap(),
            Some(revocations.clone()),
            Some(stamp),
        )
    };
    assert!(read(&board).await.is_ok());
    let board_ensures = f.calls("flow.instance.ensure").len();
    let template_creates = f.calls("flow.instantiate").len();

    assert_eq!(
        store.rollout_swe_head_persona(&change, &covered).unwrap(),
        SweHeadRolloutOutcome::Done(())
    );
    assert_eq!(
        store.catalog_plan_inputs(&agent).unwrap().applied_revision,
        expected.applied_revision
    );
    assert!(
        read(&catalog).await.is_ok(),
        "the catalog copy can read before plan apply"
    );
    assert_eq!(read(&board).await.unwrap_err().code, "sink_flow_retired");
    assert_eq!(
        store.pending_swe_head_builtin_retirements().unwrap(),
        vec![agent.clone()]
    );
    // The old runner plan is still active, but the rollout finishes the
    // flow handoff without asking the runner to apply another plan.
    f.r.retire_swe_head_builtin_copies(&agent, now + 2)
        .await
        .unwrap();
    assert!(f
        .calls("flow.instance.remove")
        .iter()
        .any(|call| call["params"]["package"] == "board-tidy"));
    assert!(f
        .calls("flow.instance.end")
        .iter()
        .any(|call| call["params"]["flow_id"] == binding.flow_id));
    assert!(store
        .pending_swe_head_builtin_retirements()
        .unwrap()
        .is_empty());

    settle(now + 3).await;
    assert_eq!(
        store.catalog_plan_inputs(&agent).unwrap().applied_revision,
        expected.applied_revision
    );
    assert_eq!(f.calls("flow.instance.ensure").len(), board_ensures);
    assert_eq!(f.calls("flow.instantiate").len(), template_creates);
    assert!(f
        .basal
        .instance("board-tidy", &agent)
        .is_some_and(|(_, removed)| removed));
    assert!(store
        .persona_flow_bindings(&agent)
        .unwrap()
        .iter()
        .all(|row| row.package != "docs-proposals"));
}

fn install_board_reader(agent: &str, package: &str) -> subc_protocol::scope::ScopeStamp {
    use subc_protocol::scope::{ScopeAttributes, ScopeKind, ScopeStamp};
    ScopeStamp::new(
        crate::scope_owner::reserved("basal"),
        "0123456789abcdef0123456789abcdef",
        1,
        ScopeKind::Head,
    )
    .with_attributes(
        ScopeAttributes::new()
            .with_flow_id(Some(
                prefrontal_core_store::flow_instance::instance_flow_id(package, agent),
            ))
            .with_flow_version(Some(1))
            .with_flow_install_id(Some(package.into()))
            .with_flow_code_hash(Some("0".repeat(64)))
            .with_agent_id(Some(agent.into())),
    )
    .with_owner_authorized(true)
}

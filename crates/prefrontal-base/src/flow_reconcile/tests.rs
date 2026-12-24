use super::*;
use crate::basal_core_client::stand_in::{Basal, Control, Dialer, Pause};
use crate::persona::revision::SourceRevisionPayload;
use prefrontal_core_store::agent_registry::{
    AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
};
use prefrontal_core_store::flow_instance::{instance_flow_id, InstanceOverride};
use prefrontal_core_store::{
    dev_descriptor, open_migrated_for_tests, PersonaActivationInput, PersonaPointerWrite,
    PersonaRevisionWrite, ScratchDir,
};
use serde_json::json;
use std::time::Duration;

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

struct Fixture {
    r: Arc<FlowReconciler>,
    basal: Arc<Basal>,
    scratch: ScratchDir,
}

#[tokio::test]
async fn catalog_flow_reference_without_legacy_or_desired_rows_never_creates_a_versioned_marker() {
    let f = Fixture::new();
    let agent = f.agent("catalog-off", None, true);
    f.activate_manifest(&agent, json!({
        "flows":[{"package":"example--flow-watch","version":1,"winning_tier":"project"}],
        "catalog_flows":[{"package":"@example/flow-watch","mapped_id":"example--flow-watch","need":"optional"}],
    }), Vec::new());
    let prepared =
        f.r.prepare(&agent, PackageCardTrigger::Reconcile, now_ms(), true)
            .await
            .unwrap();
    assert!(prepared.references.is_empty());
    assert!(prepared.markers.is_empty());
    assert!(f
        .r
        .store
        .catalog_flow_pairs(Some(&agent))
        .unwrap()
        .is_empty());
    assert!(f.r.store.flow_instances(Some(&agent)).unwrap().is_empty());
    assert!(f.calls("package.register").is_empty());
    assert!(f.calls("flow.instance.ensure").is_empty());
}

#[tokio::test]
async fn catalog_flow_pack_marker_stays_untouched_while_withdrawn_template_is_removed() {
    let f = Fixture::new();
    let agent = f.agent("catalog-held", None, true);
    let package = "example--flow-watch";
    let hash = "0".repeat(64);
    f.r.store
        .register_flow_package(
            package,
            1,
            &hash,
            &json!({"id":package,"version":1}).to_string(),
            now_ms(),
        )
        .unwrap();
    f.r.store
        .seed_legacy_catalog_flow_pack(package, 1, "@example/flow-watch", "1.0.0", &hash, now_ms())
        .unwrap();
    let row =
        f.r.store
            .upsert_flow_instance(package, &agent, Some(1), None, now_ms())
            .unwrap();
    rusqlite::Connection::open(f.scratch.join("store.db"))
        .unwrap()
        .execute(
            "UPDATE flow_instance SET declared_version=1,generation=1,marker_op='ensure',
             marker_version=1,marker_generation=1 WHERE flow_id=?1",
            [&row.flow_id],
        )
        .unwrap();
    let catalog = f.r.store.flow_instance(&row.flow_id).unwrap().unwrap();
    let template = f.legacy_template_row(&agent);
    rusqlite::Connection::open(f.scratch.join("store.db"))
        .unwrap()
        .execute(
            "UPDATE flow_instance SET declared_version=NULL,confirmed_version=1,removed_at_ms=NULL,
         generation=1 WHERE flow_id=?1",
            [&template],
        )
        .unwrap();
    f.activate(&agent, None);
    f.reconcile(&agent).await;
    assert_eq!(
        f.r.store.flow_instance(&row.flow_id).unwrap().unwrap(),
        catalog
    );
    assert!(f
        .r
        .store
        .flow_instance(&template)
        .unwrap()
        .unwrap()
        .removed_at_ms
        .is_some());
    assert!(f.calls("flow.instance.ensure").is_empty());
    let removes = f.calls("flow.instance.remove");
    assert_eq!(removes.len(), 1);
    assert_eq!(removes[0]["params"]["package"], "remind-at");
}

#[tokio::test]
async fn persona_flow_cutover_retries_pending_generation_and_approval_event_bypasses_backoff() {
    let mut f = Fixture::new();
    let catalog = Arc::new(MutableFlowCatalog(Mutex::new(Ok(Vec::new()))));
    Arc::get_mut(&mut f.r).unwrap().approval_owner =
        Arc::new(crate::flow_approvals::ApprovalOwner::new(catalog.clone()));
    let agent = f.agent("pending-approval", Some(1), true);
    let error =
        f.r.reconcile_agent(&agent, PackageCardTrigger::Flush, now_ms(), false)
            .await
            .unwrap_err();
    assert_eq!(error.code, crate::flow_approvals::CAPABILITY_REQUIRED);
    assert!(f.r.retries.lock().unwrap().contains_key(&agent));
    assert!(f.calls("package.register").is_empty());
    assert!(f.calls("flow.instance.ensure").is_empty());

    *catalog.0.lock().unwrap() = Ok(vec![
        json!({"module_id":"basal","capabilities":{"provides":[crate::flow_approvals::CAPABILITY]}}),
    ]);
    f.basal.set_package_pending("dark-wake", 1, true);
    f.reconcile(&agent).await;
    let attempts = f.calls("flow.instance.ensure");
    assert_eq!(attempts.len(), 1);
    assert_eq!(f.row(&agent).last_error.as_deref(), Some("version_pending"));
    let marker = f.row(&agent).marker.unwrap();
    let retry_at = f.r.agent_lock(&agent).lock().await.retry_at;
    f.r.reconcile_agent(&agent, PackageCardTrigger::Reconcile, retry_at - 1, true)
        .await
        .unwrap();
    assert_eq!(f.calls("flow.instance.ensure").len(), 1);
    f.r.reconcile_agent(&agent, PackageCardTrigger::Reconcile, retry_at, true)
        .await
        .unwrap();
    f.idle().await;
    assert_eq!(
        f.calls("flow.instance.ensure"),
        [attempts[0].clone(), attempts[0].clone()]
    );

    f.basal.set_package_pending("dark-wake", 1, false);
    f.r.version_changed(&crate::flow_approvals::VersionChange {
        kind: crate::flow_approvals::VersionKind::Package,
        state: crate::flow_approvals::VersionState::Active,
        flow_id: "dark-wake".into(),
        version: 1,
        seq: 1,
        at_ms: now_ms(),
        code_hash: "0".repeat(64),
        install_id: "package-install".into(),
    })
    .unwrap();
    f.idle().await;
    assert_eq!(
        f.calls("flow.instance.ensure"),
        vec![attempts[0].clone(); 3]
    );
    assert_eq!(
        f.basal.current("dark-wake", &agent),
        Some(marker.generation as u64)
    );
    assert_eq!(f.row(&agent).confirmed_version, Some(1));
}

impl Fixture {
    fn new() -> Self {
        let scratch = ScratchDir::new("flow-reconcile");
        let store = Arc::new(
            open_migrated_for_tests(&dev_descriptor(
                "flow-reconcile",
                scratch.join("store.db").to_string_lossy(),
            ))
            .unwrap(),
        );
        let basal = Arc::new(Basal::default());
        for version in [1, 2] {
            basal.set_package_pending("docs-proposals", version, true);
        }
        let client = Arc::new(BasalCoreClient::new(Arc::new(Dialer(basal.clone()))));
        let r = FlowReconciler::new(store, client, Arc::new(FixedFlowCatalog::basal_approvals()));
        for version in 1..=3 {
            let root = scratch.join(format!(".cortexkit/flows/dark-wake/{version}"));
            std::fs::create_dir_all(&root).unwrap();
            std::fs::write(root.join("script.js"), "// package script bytes\n").unwrap();
            std::fs::write(
                root.join("manifest.json"),
                json!({"format":1,"id":"dark-wake","version":version,
                "purpose":"Nudge this agent", "trigger":{"schedule":{"interval":"15m"}},
                "sinks":[{"agent":"$self","digest_max":"wake"}],"status":["$self"]})
                .to_string(),
            )
            .unwrap();
        }
        let template_root = scratch.join(".cortexkit/flows/remind-at/1");
        std::fs::create_dir_all(&template_root).unwrap();
        std::fs::write(
            template_root.join("script.js"),
            "// template script bytes\n",
        )
        .unwrap();
        std::fs::write(
            template_root.join("manifest.json"),
            json!({"format":1,"id":"remind-at","version":1,
                "purpose":"Create a parameterized reminder",
                "params":{"when":{"type":"string"}},
                "template":{"max_per_agent":1,"max_lifetime":"7d"},
                "trigger":{"schedule":{"interval":"15m"}},
                "sinks":[{"agent":"$self","digest_max":"wake"}],"status":["$self"]})
            .to_string(),
        )
        .unwrap();
        Self { r, basal, scratch }
    }

    fn agent(&self, name: &str, version: Option<i64>, known: bool) -> String {
        let binding = self.r.store.ensure_local_machine_binding().unwrap();
        let root = std::fs::canonicalize(self.scratch.path()).unwrap();
        let row = self.r.store.claim_for_create(&CreateAgentRow {
            name: name.into(), tag: "head".into(), role: AgentRole::Head,
            project_id: Some(format!("pj-{name}")), workspace_id: None, persona_ref: None,
            residence: AgentResidence { machine_id: binding.machine_id, harness: ResidenceHarness::Pi,
                address_json: json!({"v":1,"route":"pi_plugin","session":name,"registration_id":format!("reg-{name}"),
                    "project_root":root,"project_id":format!("pj-{name}"),"connection_epoch":1,"generation":1}).to_string(),
                epoch: 1, state: ResidenceState::Live }, created_at_ms: 1,
        }, Some("ws-reconcile")).unwrap();
        if known {
            self.basal.agent(&row.agent_id);
        }
        self.activate(&row.agent_id, version);
        row.agent_id
    }

    fn activate(&self, agent: &str, version: Option<i64>) {
        let flows: Vec<Value> = version
            .into_iter()
            .map(|v| json!({"package":"dark-wake","version":v,"winning_tier":"project"}))
            .collect();
        self.activate_flows(agent, flows);
    }

    fn activate_flows(&self, agent: &str, flows: Vec<Value>) {
        use crate::persona::revision::{SourceLayerDigest, SourceLayerKind};
        let layers = if flows.iter().any(|flow| flow["winning_tier"] == "registry") {
            vec![SourceLayerDigest {
                tier: "project".into(),
                logical_path: "personas/flow-test".into(),
                sha256: "19".repeat(32),
                source_kind: Some(SourceLayerKind::LocalPackage),
            }]
        } else {
            Vec::new()
        };
        self.activate_flows_with_layers(agent, flows, layers);
    }

    fn activate_flows_with_layers(
        &self,
        agent: &str,
        flows: Vec<Value>,
        layers: Vec<crate::persona::revision::SourceLayerDigest>,
    ) {
        self.activate_manifest(agent, json!({"flows":flows}), layers);
    }

    fn activate_manifest(
        &self,
        agent: &str,
        manifest: Value,
        layers: Vec<crate::persona::revision::SourceLayerDigest>,
    ) {
        let target = crate::persona::ledger::expand_selected_targets(
            &self.r.store,
            &PersonaLedgerScope::Agent(agent.into()),
        )
        .unwrap()
        .targets
        .pop()
        .unwrap();
        let payload = SourceRevisionPayload {
            schema: "persona-source-revision/v1".into(),
            role: if layers.iter().any(|layer| {
                layer.source_kind == Some(crate::persona::revision::SourceLayerKind::Embedded)
            }) {
                "swe-head".into()
            } else {
                target.role
            },
            layers,
            manifest,
            extends: Vec::new(),
            skills: Vec::new(),
            catalog_pin: None,
        };
        let hash = payload.source_revision_hash();
        self.r
            .store
            .commit_persona_activation(&PersonaActivationInput {
                actor_subject: "operator".into(),
                actor_id: "operator".into(),
                selector: target.target.clone(),
                reason: "activate flow reference".into(),
                created_at: now_ms(),
                changes: vec![PersonaPointerWrite {
                    target: target.target,
                    role: payload.role.clone(),
                    source_revision_hash: hash.clone(),
                }],
                expected_active: None,
                revisions: vec![PersonaRevisionWrite {
                    source_revision_hash: hash,
                    role: payload.role.clone(),
                    payload_json: payload.canonical_json(),
                    template_bundle_json: "{}".into(),
                    created_at: now_ms(),
                }],
                renders: Vec::new(),
                fail_after_pointer_writes: None,
            })
            .unwrap();
    }

    fn row(&self, agent: &str) -> FlowInstanceRow {
        self.r
            .store
            .flow_instance(&instance_flow_id("dark-wake", agent))
            .unwrap()
            .unwrap()
    }

    fn legacy_template_row(&self, agent: &str) -> String {
        let row = self
            .r
            .store
            .upsert_flow_instance("remind-at", agent, Some(1), None, now_ms())
            .unwrap();
        // Older cores declared templates as bare instances even after
        // registration proved that they required parameters.
        rusqlite::Connection::open(self.scratch.join("store.db"))
            .unwrap()
            .execute(
                "UPDATE flow_instance SET declared_version=1 WHERE flow_id=?1",
                [&row.flow_id],
            )
            .unwrap();
        row.flow_id
    }

    fn approve(&self, version: i64) {
        self.approve_package("dark-wake", version);
    }

    fn register_embedded(&self, package: &str, version: i64) {
        use crate::flow_package_resolve::embedded::read;
        if self
            .r
            .store
            .flow_package(package, version)
            .unwrap()
            .is_some()
        {
            return;
        }
        let script = read(package, version as u64, "script.js").unwrap();
        let manifest = read(package, version as u64, "manifest.json").unwrap();
        let reply = self
            .basal
            .apply(json!({
                "method": "package.register", "params": {"script": script, "manifest": manifest},
            }))
            .unwrap();
        self.r
            .store
            .register_flow_package(
                package,
                version,
                reply["code_hash"].as_str().unwrap(),
                manifest,
                now_ms(),
            )
            .unwrap();
    }

    fn approve_package(&self, package: &str, version: i64) {
        self.basal
            .set_package_pending(package, version as u64, false);
        // Some scenarios also assert stored local package state.
        self.r
            .store
            .set_flow_package_approval(package, version, PackageApprovalState::Approved, now_ms())
            .unwrap();
        assert_eq!(
            self.r
                .store
                .flow_package(package, version)
                .unwrap()
                .unwrap()
                .approval_state,
            PackageApprovalState::Approved
        );
    }

    fn calls(&self, op: &str) -> Vec<Value> {
        self.basal
            .sends
            .lock()
            .unwrap()
            .iter()
            .filter(|v| v["method"] == op)
            .cloned()
            .collect()
    }

    async fn idle(&self) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while Arc::strong_count(&self.r) > 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("reconcile did not complete");
    }

    async fn reconcile(&self, agent: &str) {
        self.r
            .reconcile_agent(agent, PackageCardTrigger::Flush, now_ms(), false)
            .await
            .unwrap();
        self.idle().await;
    }

    async fn installed(&self, agent: &str) {
        self.declare_unapproved(agent).await;
        self.approve(self.row(agent).declared_version.unwrap());
        approval_changed(
            &self.r,
            "dark-wake",
            self.row(agent).declared_version.unwrap(),
        )
        .unwrap();
        self.idle().await;
        assert!(self.row(agent).confirmed_version.is_some());
    }

    async fn declare_unapproved(&self, agent: &str) {
        // Seed registrations and declarations without admitting a run.
        let prepared = self
            .r
            .prepare(agent, PackageCardTrigger::Flush, now_ms(), false)
            .await
            .unwrap();
        assert!(prepared.markers.is_empty());
    }

    async fn assert_waits_for_basal(&self, agent: &str) {
        let error = self
            .r
            .reconcile_agent(agent, PackageCardTrigger::Flush, now_ms(), false)
            .await
            .unwrap_err();
        assert_eq!(error.code, crate::flow_approvals::CAPABILITY_REQUIRED);
    }

    fn restart(self) -> Self {
        let Self { r, basal, scratch } = self;
        assert_eq!(
            Arc::strong_count(&r),
            1,
            "stop all workers before reopening"
        );
        let client = r.basal.clone();
        drop(r);
        let store = Arc::new(
            open_migrated_for_tests(&dev_descriptor(
                "flow-reconcile",
                scratch.join("store.db").to_string_lossy(),
            ))
            .unwrap(),
        );
        Self {
            r: FlowReconciler::new(
                store.clone(),
                client,
                Arc::new(FixedFlowCatalog::basal_approvals()),
            ),
            basal,
            scratch,
        }
    }

    fn restart_with_fresh_client(self) -> Self {
        let mut f = self.restart();
        Arc::get_mut(&mut f.r).unwrap().basal =
            Arc::new(BasalCoreClient::new(Arc::new(Dialer(f.basal.clone()))));
        f
    }

    async fn recover(&self) {
        sweep(&self.r, now_ms() + 1_000_000).await.unwrap();
        self.idle().await;
    }

    fn revoked(&self, agent: &str) {
        let row = self.row(agent);
        assert!(row.removed_at_ms.is_some());
        assert!(row.admitted_versions.is_empty());
        assert!(self
            .r
            .store
            .flow_instance_scope(&row.flow_id)
            .unwrap()
            .is_none());
    }
}

#[tokio::test]
async fn first_party_one_shot_templates_wait_for_basal_approval_ownership() {
    let mut f = Fixture::new();
    let catalog = Arc::new(MutableFlowCatalog(Mutex::new(Ok(Vec::new()))));
    Arc::get_mut(&mut f.r).unwrap().approval_owner =
        Arc::new(crate::flow_approvals::ApprovalOwner::new(catalog.clone()));
    let agent = f.agent("one-shot-templates", Some(1), true);
    let packages = [
        (
            "remind-at",
            3,
            "23781cae4a07cd419db5356bfa3b5d92243049a1671a497ee5db63a20c80a5e7",
        ),
        (
            "watch-file",
            3,
            "a7e71cc627ab959e3ae865897e7969615da0a6ca143cf12249fae6942643448b",
        ),
        (
            "watch-git",
            3,
            "00591a182c2cac5c967fe90b6f24666f640c50f31bc86588abda0cd70c37668d",
        ),
        (
            "watch-github",
            4,
            "be36df261ee3ca6d14fea5b826e0e682c800c5b36380cf7dd2dd96c547f70da1",
        ),
        (
            "github-commit-ci",
            2,
            "791b82a0240d0d213a7702e700281d6245779eae1d7e246d060154fe55e9e234",
        ),
    ];
    f.activate_flows(
        &agent,
        packages
            .iter()
            .map(|(package, version, _)| {
                json!({"package":package,"version":version,"winning_tier":"registry"})
            })
            .collect(),
    );

    f.assert_waits_for_basal(&agent).await;
    assert!(f.calls("package.register").is_empty());
    assert!(f.calls("package.get").is_empty());
    for (package, version, _) in packages {
        assert!(f.r.store.flow_package(package, version).unwrap().is_none());
    }

    *catalog.0.lock().unwrap() = Ok(vec![json!({
        "module_id":"basal", "capabilities":{"provides":[crate::flow_approvals::CAPABILITY]},
    })]);
    f.reconcile(&agent).await;

    assert_eq!(f.calls("package.register").len(), packages.len());
    assert!(f.calls("package.get").is_empty());
    for (package, version, hash) in packages {
        let row = f.r.store.flow_package(package, version).unwrap().unwrap();
        assert_eq!(row.code_hash, hash, "{package}/{version}");
        assert_eq!(row.approval_state, PackageApprovalState::Pending);
        assert!(row.elicitation_id.is_none(), "{package}/{version}");
        assert!(f
            .r
            .store
            .flow_instance(&instance_flow_id(package, &agent))
            .unwrap()
            .is_none());
    }
    assert!(f.calls("flow.instance.ensure").is_empty());
}

#[tokio::test]
async fn active_template_upgrade_waits_for_basal_even_when_older_version_is_approved() {
    let mut f = Fixture::new();
    let catalog = Arc::new(MutableFlowCatalog(Mutex::new(Ok(Vec::new()))));
    Arc::get_mut(&mut f.r).unwrap().approval_owner =
        Arc::new(crate::flow_approvals::ApprovalOwner::new(catalog.clone()));
    let agent = f.agent("template-upgrade", None, true);
    let packages = [("watch-git", 3, 4), ("remind-at", 4, 5)];
    f.activate_flows(
        &agent,
        packages
            .iter()
            .map(|(package, old, _)| {
                json!({"package":package,"version":old,"winning_tier":"registry"})
            })
            .collect(),
    );
    f.assert_waits_for_basal(&agent).await;
    for (package, old, _) in packages {
        f.register_embedded(package, old);
        f.approve_package(package, old);
    }
    f.activate_flows(
        &agent,
        packages
            .iter()
            .map(|(package, _, new)| {
                json!({"package":package,"version":new,"winning_tier":"registry"})
            })
            .collect(),
    );
    for (package, _, new) in packages {
        let row =
            f.r.store
                .upsert_flow_instance(package, &agent, Some(new), None, now_ms())
                .unwrap();
        rusqlite::Connection::open(f.scratch.join("store.db"))
            .unwrap()
            .execute(
                "UPDATE flow_instance SET declared_version=?2,removed_at_ms=1 WHERE flow_id=?1",
                rusqlite::params![row.flow_id, new],
            )
            .unwrap();
        assert!(f.r.store.flow_package(package, new).unwrap().is_none());
    }

    f.assert_waits_for_basal(&agent).await;
    for (package, _, new) in packages {
        assert!(f.r.store.flow_package(package, new).unwrap().is_none());
    }
    *catalog.0.lock().unwrap() = Ok(vec![json!({
        "module_id":"basal", "capabilities":{"provides":[crate::flow_approvals::CAPABILITY]},
    })]);
    f.reconcile(&agent).await;

    for (package, old, new) in packages {
        let registered = f.r.store.flow_package(package, new).unwrap().unwrap();
        assert_eq!(registered.approval_state, PackageApprovalState::Pending);
        assert!(registered.elicitation_id.is_none(), "{package}/{new}");
        assert_eq!(
            f.r.store
                .flow_package(package, old)
                .unwrap()
                .unwrap()
                .approval_state,
            PackageApprovalState::Approved
        );
    }
    assert_eq!(f.calls("package.register").len(), 4);
    assert!(f.calls("flow.instance.ensure").is_empty());
}

#[tokio::test]
async fn unregistered_reference_logs_change_per_agent_and_reset_after_resolution() {
    let f = Fixture::new();
    let a = f.agent("missing-a", None, true);
    let b = f.agent("missing-b", None, true);
    let root = f.scratch.join(".cortexkit/flows/remind-at/1");
    let manifest = std::fs::read_to_string(root.join("manifest.json")).unwrap();
    let flows = vec![json!({"package":"remind-at","version":1,"winning_tier":"project"})];
    f.activate_flows(&a, flows.clone());
    f.activate_flows(&b, flows);
    std::fs::remove_file(root.join("manifest.json")).unwrap();
    let captured = crate::log_capture::LogCapture::default();
    let _subscriber = tracing::subscriber::set_default(captured.clone());
    for agent in [&a, &a, &b, &b] {
        f.reconcile(agent).await;
    }
    std::fs::write(root.join("manifest.json"), "{").unwrap();
    f.reconcile(&a).await;
    f.reconcile(&a).await;
    std::fs::write(root.join("manifest.json"), &manifest).unwrap();
    f.reconcile(&a).await;
    std::fs::remove_file(root.join("manifest.json")).unwrap();
    f.reconcile(&a).await;
    f.reconcile(&a).await;
    f.activate_flows(
        &a,
        vec![json!({"package":"remind-at","version":2,"winning_tier":"project"})],
    );
    f.reconcile(&a).await;
    f.reconcile(&a).await;
    let entries: Vec<_> = captured
        .entries()
        .into_iter()
        .filter(|(_, line)| line.contains("flow package reference is unregistered"))
        .collect();
    assert_eq!(entries.len(), 5, "{entries:?}");
    assert!(entries[0].1.contains(&a));
    assert!(entries[0].1.contains("package=remind-at"));
    assert!(entries[0].1.contains("version=1"));
    assert!(entries[0].1.contains("package_source_missing"));
    let package_leaf = PathBuf::from("remind-at").join("1");
    let logged_leaf = format!("{package_leaf:?}");
    assert!(
        entries[0].1.contains(logged_leaf.trim_matches('"')),
        "{}",
        entries[0].1
    );
    assert!(entries[1].1.contains(&b));
    assert!(entries[2].1.contains("package_manifest_invalid"));
    assert!(entries[3].1.contains("package_source_missing"));
    assert!(entries[4].1.contains("version=2"));
}

#[tokio::test]
async fn scheduling_logs_backoff_no_target_lock_wait_and_unchanged_sweep_once() {
    let f = Fixture::new();
    let agent = f.agent("scheduling", None, true);
    let captured = crate::log_capture::LogCapture::default();
    let _subscriber = tracing::subscriber::set_default(captured.clone());
    let lock = f.r.agent_lock(&agent);
    lock.lock().await.retry_at = 100;
    for now in [1, 2] {
        f.r.reconcile_agent(&agent, PackageCardTrigger::Reconcile, now, true)
            .await
            .unwrap();
    }
    lock.lock().await.retry_at = 200;
    f.r.reconcile_agent(&agent, PackageCardTrigger::Reconcile, 3, true)
        .await
        .unwrap();
    for _ in 0..2 {
        f.r.reconcile_agent("unknown-agent", PackageCardTrigger::Reconcile, 300, true)
            .await
            .unwrap();
    }
    let held = lock.lock().await;
    let work =
        f.r.reconcile_agent(&agent, PackageCardTrigger::Reconcile, 300, true);
    let release = async {
        tokio::task::yield_now().await;
        drop(held);
    };
    let (outcome, ()) = tokio::join!(work, release);
    outcome.unwrap();
    for _ in 0..3 {
        sweep(&f.r, 300).await.unwrap();
    }
    let entries = captured.entries();
    let lines: Vec<_> = entries.iter().map(|(_, line)| line).collect();
    let count = |step: &str| {
        lines
            .iter()
            .filter(|line| line.contains(&format!("step=\"{step}\"")))
            .count()
    };
    assert_eq!(count("backoff"), 2, "{lines:?}");
    assert_eq!(count("no_target"), 1, "{lines:?}");
    assert_eq!(count("agent_lock_busy"), 1, "{lines:?}");
    assert_eq!(count("no_active_flow_references"), 1, "{lines:?}");
    assert_eq!(count("unchanged_watermark"), 1, "{lines:?}");
    for (level, line) in entries
        .iter()
        .filter(|(_, line)| line.contains("flow reconciliation scheduling"))
    {
        let routine = ["no_active_flow_references", "unchanged_watermark"]
            .iter()
            .any(|step| line.contains(&format!("step=\"{step}\"")));
        assert_eq!(
            *level,
            if routine {
                tracing::Level::INFO
            } else {
                tracing::Level::WARN
            },
            "{line}"
        );
    }
    assert!(lines
        .iter()
        .any(|line| line.contains("retry_at") && line.contains("200")));
}

#[tokio::test]
async fn quiet_sweeps_do_not_hash_agent_diagnostics() {
    let f = Fixture::new();
    let first = f.agent("quiet-first", Some(1), true);
    f.installed(&first).await;
    for i in 0..5 {
        let agent = f.agent(&format!("quiet-{i}"), Some(1), true);
        f.reconcile(&agent).await;
        if i == 4 {
            set_residence(&f, &agent, "archived", 1);
        }
    }
    f.recover().await;
    assert_eq!(f.r.agents.lock().unwrap().len(), 6);
    let captured = crate::log_capture::LogCapture::default();
    let _subscriber = tracing::subscriber::set_default(captured.clone());
    let quiet_logs = || {
        captured
            .entries()
            .into_iter()
            .filter(|(_, line)| line.contains("step=\"unchanged_watermark\""))
            .count()
    };
    let now = now_ms();
    sweep(&f.r, now).await.unwrap();
    assert_eq!(quiet_logs(), 1);
    let hashes = f.r.diagnostic_hashes.load(Ordering::Relaxed);
    sweep(&f.r, now + 5_000).await.unwrap();
    assert_eq!(f.r.diagnostic_hashes.load(Ordering::Relaxed), hashes);
    assert_eq!(quiet_logs(), 1);

    f.r.forget_quiet_recovery();
    *f.r.last_recovery_watermark.lock().unwrap() = None;
    sweep(&f.r, now + 10_000).await.unwrap();
    sweep(&f.r, now + 15_000).await.unwrap();
    assert_eq!(quiet_logs(), 2);
}

#[tokio::test]
async fn persona_removes_only_a_confirmed_template_instance() {
    let f = Fixture::new();
    let agent = f.agent("legacy-template", Some(1), true);
    f.activate_flows(
        &agent,
        vec![json!({"package":"remind-at","version":1,"winning_tier":"project"})],
    );
    f.declare_unapproved(&agent).await;
    f.approve_package("remind-at", 1);
    f.legacy_template_row(&agent);

    // Seed the old, already-applied state in both Basal and the durable ledger.
    let reply =
        f.r.basal
            .instance_ensure(&InstanceEnsureParams {
                package: "remind-at".into(),
                version: 1,
                agent_id: agent.clone(),
                generation: 1,
            })
            .await
            .unwrap();
    let flow_id = instance_flow_id("remind-at", &agent);
    let marker =
        f.r.store
            .commit_flow_instance_marker(&flow_id, InstanceOp::Ensure { version: 1 }, now_ms())
            .unwrap();
    assert_eq!(reply.generation, marker.generation as u64);
    f.r.store
        .record_flow_instance_reply(
            &flow_id,
            marker.generation,
            InstanceReply::Applied,
            now_ms(),
        )
        .unwrap();
    assert_eq!(
        f.r.store
            .flow_instance(&flow_id)
            .unwrap()
            .unwrap()
            .confirmed_version,
        Some(1)
    );

    f.reconcile(&agent).await;
    assert_eq!(f.calls("flow.instance.remove").len(), 1);
    assert_eq!(f.basal.instance("remind-at", &agent), Some((1, true)));
    assert_eq!(
        f.r.store
            .flow_instance(&flow_id)
            .unwrap()
            .unwrap()
            .confirmed_version,
        None
    );
    assert_eq!(f.r.store.flow_recovery_unconverged_count().unwrap(), 0);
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
async fn activation_removal_revokes_immediately_and_restart_still_removes_at_basal() {
    let f = Fixture::new();
    let a = f.agent("alpha", Some(1), true);
    f.installed(&a).await;
    let before = f.row(&a);
    assert_eq!(f.basal.instance("dark-wake", &a), Some((1, false)));
    f.activate(&a, None);
    // Read synchronously, without yielding to any Tokio reconciliation.
    assert!(f
        .r
        .store
        .flow_instance_scope(&before.flow_id)
        .unwrap()
        .is_none());
    let withdrawn = f.row(&a);
    assert_eq!(withdrawn.declared_version, None);
    assert_eq!(withdrawn.confirmed_version, Some(1));
    assert_eq!(withdrawn.generation, before.generation);
    assert_eq!(withdrawn.removed_at_ms, None);
    assert!(withdrawn.marker.is_none());
    assert!(f.calls("flow.instance.remove").is_empty());

    // Crash after the activation commit, before a reconcile or marker.
    let f = f.restart();
    assert!(f
        .r
        .store
        .flow_instance_scope(&before.flow_id)
        .unwrap()
        .is_none());
    f.recover().await;
    f.revoked(&a);
    assert_eq!(f.row(&a).confirmed_version, None);
    assert_eq!(f.basal.instance("dark-wake", &a), Some((1, true)));
    let removes = f.calls("flow.instance.remove");
    assert_eq!(removes.len(), 1);
    assert_eq!(removes[0]["params"]["generation"], before.generation + 1);
    f.recover().await;
    assert_eq!(f.calls("flow.instance.remove").len(), 1);
}

#[tokio::test]
async fn activation_removal_of_uncertain_ensure_still_sends_basal_remove_after_restart() {
    let f = Fixture::new();
    let a = f.agent("alpha", Some(1), true);
    f.declare_unapproved(&a).await;
    f.approve(1);
    let marker =
        f.r.prepare(&a, PackageCardTrigger::Reconcile, now_ms(), false)
            .await
            .unwrap()
            .markers
            .pop()
            .unwrap();
    assert_eq!(marker.operation, InstanceOp::Ensure { version: 1 });
    assert_eq!(f.row(&a).confirmed_version, None);
    f.activate(&a, None);
    assert_eq!(f.row(&a).marker, Some(marker.clone()));
    let f = f.restart();
    f.recover().await;
    f.revoked(&a);
    assert!(f.calls("flow.instance.ensure").is_empty());
    let removes = f.calls("flow.instance.remove");
    assert_eq!(removes.len(), 1);
    assert_eq!(removes[0]["params"]["generation"], marker.generation + 1);
    assert!(f.row(&a).marker.is_none());
}

#[tokio::test]
async fn crash_after_activation_approval_and_disposal_commits_is_repaired() {
    let f = Fixture::new();
    f.basal.set_package_pending("dark-wake", 1, true);
    let a = f.agent("alpha", Some(1), true);
    assert!(f.r.store.flow_instances(None).unwrap().is_empty());
    let f = f.restart();
    f.recover().await;
    assert_eq!(f.row(&a).confirmed_version, None);
    f.approve(1);
    // Basal approved while core was down; core must retry its pending marker.
    let f = f.restart();
    f.recover().await;
    assert_eq!(f.row(&a).confirmed_version, Some(1));
    f.r.store.dispose_agent(&a, now_ms()).unwrap();
    let f = f.restart();
    f.recover().await;
    f.revoked(&a);
    assert_eq!(f.row(&a).confirmed_version, None);
    let sends = f.basal.sends.lock().unwrap().len();
    f.recover().await;
    assert_eq!(f.basal.sends.lock().unwrap().len(), sends);
}

#[tokio::test]
async fn crash_after_one_of_two_ensures_recovers_without_duplicate_rows_or_calls() {
    let f = Fixture::new();
    let a = f.agent("alpha", Some(1), true);
    let b = f.agent("beta", Some(1), true);
    f.declare_unapproved(&a).await;
    f.approve(1);
    let marker =
        f.r.prepare(&a, PackageCardTrigger::Reconcile, now_ms(), false)
            .await
            .unwrap()
            .markers
            .pop()
            .unwrap();
    let reply = f.r.transmit(&marker, false, None).await;
    f.r.store
        .record_flow_instance_reply(&marker.flow_id, marker.generation, reply, now_ms())
        .unwrap();
    assert_eq!(f.calls("flow.instance.ensure").len(), 1);
    assert!(f.r.store.flow_instances(Some(&b)).unwrap().is_empty());
    let f = f.restart();
    f.recover().await;
    assert_eq!(f.r.store.flow_instances(None).unwrap().len(), 2);
    assert_eq!(f.row(&b).confirmed_version, Some(1));
    f.recover().await;
    assert_eq!(f.calls("flow.instance.ensure").len(), 2);
}

#[tokio::test]
async fn crash_between_marker_and_send_recovers_same_generation_exactly_once() {
    let f = Fixture::new();
    let a = f.agent("alpha", Some(1), true);
    f.declare_unapproved(&a).await;
    f.approve(1);
    let marker =
        f.r.prepare(&a, PackageCardTrigger::Reconcile, now_ms(), false)
            .await
            .unwrap()
            .markers
            .pop()
            .unwrap();
    assert_eq!(f.row(&a).marker, Some(marker.clone()));
    assert!(f.calls("flow.instance.ensure").is_empty());
    let f = f.restart();
    f.recover().await;
    f.recover().await;
    let calls = f.calls("flow.instance.ensure");
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0]["params"]["generation"], marker.generation);
    assert_eq!(f.row(&a).generation, marker.generation);
    assert!(f.row(&a).marker.is_none());
}

async fn paused_upgrade_removed(terminal: bool) {
    let f = Fixture::new();
    let a = f.agent("alpha", Some(1), true);
    f.installed(&a).await;
    f.activate(&a, Some(2));
    f.declare_unapproved(&a).await;
    f.approve(2);
    let pause = Arc::new(Pause::default());
    f.basal.control(Control::PauseBefore(pause.clone()));
    f.r.reconcile_agent(&a, PackageCardTrigger::Reconcile, now_ms(), false)
        .await
        .unwrap();
    pause.entered.notified().await;
    let g = f.row(&a).generation;
    if terminal {
        f.r.store.dispose_agent(&a, now_ms()).unwrap();
    } else {
        f.activate(&a, None);
    }
    f.r.reconcile_agent(&a, PackageCardTrigger::Reconcile, now_ms(), false)
        .await
        .unwrap();
    f.revoked(&a);
    tokio::time::timeout(Duration::from_secs(10), async {
        while f.row(&a).confirmed_version.is_some() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(f.row(&a).generation, g + 1);
    assert_eq!(f.basal.current("dark-wake", &a), Some((g + 1) as u64));
    pause.release.notify_one();
    f.idle().await;
    assert_eq!(f.basal.instance("dark-wake", &a), Some((1, true)));
    assert_eq!(f.row(&a).confirmed_version, None);
    f.revoked(&a);
    // Replay the delayed request to observe the exact contract refusal too.
    let late = f.calls("flow.instance.ensure").last().unwrap().clone();
    let refusal = f.basal.apply(late).unwrap_err();
    assert_eq!(refusal.code, "generation_stale");
    assert_eq!(refusal.detail.unwrap()["current"], g + 1);
}

#[tokio::test]
async fn paused_v2_ensure_is_superseded_by_remove_without_waiting() {
    paused_upgrade_removed(false).await;
}

#[tokio::test]
async fn paused_v2_ensure_is_superseded_by_disposal_without_waiting() {
    paused_upgrade_removed(true).await;
}

#[tokio::test]
async fn v2_round_trip_records_reply_before_crash_then_corrects_v1_at_new_generation() {
    let f = Fixture::new();
    let a = f.agent("alpha", Some(1), true);
    f.installed(&a).await;
    f.activate(&a, Some(2));
    f.declare_unapproved(&a).await;
    f.approve(2);
    let marker =
        f.r.prepare(&a, PackageCardTrigger::Reconcile, now_ms(), false)
            .await
            .unwrap()
            .markers
            .pop()
            .unwrap();
    let reply = f.r.transmit(&marker, false, None).await;
    assert_eq!(f.basal.instance("dark-wake", &a), Some((2, false)));
    f.activate(&a, Some(1));
    f.r.store
        .record_flow_instance_reply(&marker.flow_id, marker.generation, reply, now_ms())
        .unwrap();
    assert_eq!(f.row(&a).confirmed_version, Some(2));
    assert!(f.row(&a).marker.is_none());
    let f = f.restart();
    f.recover().await;
    assert_eq!(f.row(&a).confirmed_version, Some(1));
    assert_eq!(f.row(&a).generation, marker.generation + 1);
    // The direct fixture marker used local admission for v2; normal
    // reconciliation leaves v1 admission to Basal.
    assert_eq!(f.row(&a).admitted_versions, vec![2]);
    f.recover().await;
    assert_eq!(f.calls("flow.instance.ensure").len(), 3);
}

#[tokio::test]
async fn applied_v2_reply_recovery_keeps_v2_when_v3_is_pending() {
    let f = Fixture::new();
    let a = f.agent("alpha", Some(1), true);
    f.installed(&a).await;
    f.activate(&a, Some(2));
    f.declare_unapproved(&a).await;
    f.approve(2);
    let marker =
        f.r.prepare(&a, PackageCardTrigger::Reconcile, now_ms(), false)
            .await
            .unwrap()
            .markers
            .pop()
            .unwrap();
    // Simulate death after basal applied the call, before recording its reply.
    assert_eq!(
        f.r.transmit(&marker, false, None).await,
        InstanceReply::Applied
    );
    f.activate(&a, Some(3));
    f.basal.set_package_pending("dark-wake", 3, true);
    let f = f.restart();
    f.recover().await;
    assert_eq!(f.row(&a).confirmed_version, Some(2));
    assert_eq!(f.row(&a).generation, marker.generation + 1);
    assert_eq!(f.row(&a).last_error.as_deref(), Some("version_pending"));
    assert_eq!(f.calls("flow.instance.ensure").len(), 4); // includes resend and v3 refusal
    let sends = f.basal.sends.lock().unwrap().len();
    let retry_at = f.r.agent_lock(&a).lock().await.retry_at;
    sweep(&f.r, retry_at - 1).await.unwrap();
    f.idle().await;
    assert_eq!(f.basal.sends.lock().unwrap().len(), sends);
    assert_eq!(
        f.r.queued_summary(&a).unwrap()[0].action,
        FlowAction::Pending
    );
}

#[tokio::test]
async fn unconfirmed_removal_tombstone_is_swept_and_readdition_keeps_identity() {
    let f = Fixture::new();
    let a = f.agent("alpha", Some(1), true);
    f.installed(&a).await;
    let id = f.row(&a).flow_id;
    f.activate(&a, None);
    let marker =
        f.r.prepare(&a, PackageCardTrigger::Reconcile, now_ms(), false)
            .await
            .unwrap()
            .markers
            .pop()
            .unwrap();
    f.revoked(&a);
    let f = f.restart();
    f.recover().await;
    assert_eq!(f.row(&a).confirmed_version, None);
    assert_eq!(
        f.calls("flow.instance.remove")[0]["params"]["generation"],
        marker.generation
    );
    f.activate(&a, Some(1));
    f.reconcile(&a).await;
    assert_eq!(f.row(&a).flow_id, id);
    assert_eq!(f.row(&a).generation, marker.generation + 1);
}

#[tokio::test]
async fn agent_unknown_clears_marker_backs_off_then_recovers_at_new_generation() {
    let f = Fixture::new();
    let a = f.agent("alpha", Some(1), false);
    f.declare_unapproved(&a).await;
    f.approve(1);
    f.reconcile(&a).await;
    let row = f.row(&a);
    assert_eq!(row.last_error.as_deref(), Some("agent_unknown"));
    assert_eq!(row.confirmed_version, None);
    assert!(row.marker.is_none());
    assert_eq!(
        f.r.queued_summary(&a).unwrap()[0].reason.as_deref(),
        Some("agent_unknown")
    );
    sweep(&f.r, now_ms()).await.unwrap();
    f.idle().await;
    assert_eq!(f.calls("flow.instance.ensure").len(), 1);
    f.basal.agent(&a);
    f.recover().await;
    assert_eq!(f.row(&a).confirmed_version, Some(1));
    assert_eq!(f.row(&a).generation, row.generation + 1);
    assert_eq!(f.r.store.flow_instances(None).unwrap().len(), 1);
}

#[tokio::test]
async fn version_bump_keeps_old_version_pending_and_disable_wins_over_approved_pin() {
    let f = Fixture::new();
    let a = f.agent("alpha", Some(1), true);
    f.installed(&a).await;
    f.activate(&a, Some(2));
    f.declare_unapproved(&a).await;
    assert_eq!(f.calls("flow.instance.ensure").len(), 1);
    assert_eq!(f.row(&a).confirmed_version, Some(1));
    let summary = f.r.queued_summary(&a).unwrap();
    assert_eq!(summary[0].action, FlowAction::Pending);
    assert_eq!(summary[0].reason.as_deref(), Some("pending"));
    f.approve(2);
    let id = f.row(&a).flow_id;
    f.r.store
        .set_flow_instance_override(&id, InstanceOverride::PinVersion(1), now_ms())
        .unwrap();
    f.reconcile(&a).await;
    assert_eq!(f.calls("flow.instance.ensure").len(), 1);
    f.r.store
        .set_flow_instance_override(&id, InstanceOverride::Disabled, now_ms())
        .unwrap();
    assert_eq!(
        override_changed(&f.r, &a).unwrap()[0].action,
        FlowAction::Remove
    );
    f.idle().await;
    f.revoked(&a);
    f.reconcile(&a).await;
    f.recover().await;
    assert_eq!(f.calls("flow.instance.ensure").len(), 1);
    assert!(f.row(&a).disabled);
    f.r.store
        .set_flow_instance_override(&id, InstanceOverride::Clear, now_ms())
        .unwrap();
    override_changed(&f.r, &a).unwrap();
    f.idle().await;
    assert_eq!(f.row(&a).confirmed_version, Some(2));
}

#[tokio::test]
async fn merged_source_is_removed_and_never_reassigned_to_target() {
    let f = Fixture::new();
    let a = f.agent("alpha", Some(1), true);
    f.installed(&a).await;
    let b = f.agent("beta", None, true);
    f.r.store.merge_agent(&a, &b, now_ms()).unwrap();
    terminal_agent(&f.r, &a).unwrap();
    f.idle().await;
    f.recover().await;
    f.revoked(&a);
    assert_eq!(f.basal.instance("dark-wake", &a), Some((1, true)));
    assert!(f.r.store.flow_instances(Some(&b)).unwrap().is_empty());
    assert!(f.basal.instance("dark-wake", &b).is_none());
}

#[tokio::test]
async fn sweep_retires_an_ended_agents_lock_after_its_last_lease() {
    let f = Fixture::new();
    let ended = f.agent("ended", Some(1), true);
    f.installed(&ended).await;
    let live = f.agent("live", Some(1), true);
    f.reconcile(&live).await;
    f.recover().await;
    f.r.store.merge_agent(&ended, &live, now_ms()).unwrap();
    terminal_agent(&f.r, &ended).unwrap();
    f.idle().await;
    f.revoked(&ended);

    let lease = f.r.agent_lock(&ended);
    let held = lease.lock().await;
    tokio::time::timeout(Duration::from_secs(10), f.recover())
        .await
        .expect("an ended agent must not be in the sweep's work set");
    let another = f.r.agent_lock(&ended);
    assert!(
        another.try_lock().is_err(),
        "a held lock must not be replaced"
    );
    drop(held);
    drop(lease);
    assert!(f.r.agents.lock().unwrap().contains_key(&ended));
    drop(another);
    let agents = f.r.agents.lock().unwrap();
    assert!(!agents.contains_key(&ended));
    assert!(agents.contains_key(&live));
}

#[tokio::test]
async fn delayed_provider_flush_returns_queued_only_and_completion_is_in_rows() {
    let f = Fixture::new();
    let a = f.agent("alpha", Some(1), true);
    f.declare_unapproved(&a).await;
    f.approve(1);
    let pause = Arc::new(Pause::default());
    f.basal.control(Control::PauseReply(pause.clone()));
    let summary = tokio::time::timeout(Duration::from_millis(100), async {
        first_serve(&f.r, &a).unwrap()
    })
    .await
    .unwrap();
    assert_eq!(summary[0].state, "queued");
    assert_eq!(summary[0].action, FlowAction::Ensure);
    pause.entered.notified().await;
    assert_eq!(f.row(&a).confirmed_version, None);
    assert!(f.row(&a).marker.is_some());
    // A second trigger cannot send an ensure until that marker converges.
    f.r.reconcile_agent(&a, PackageCardTrigger::Reconcile, now_ms(), false)
        .await
        .unwrap();
    assert_eq!(f.calls("flow.instance.ensure").len(), 1);
    pause.release.notify_one();
    f.idle().await;
    assert_eq!(f.row(&a).confirmed_version, Some(1));
}

#[tokio::test]
async fn transport_uncertainty_retains_marker_and_resends_identical_generation() {
    let f = Fixture::new();
    let a = f.agent("alpha", Some(1), true);
    f.declare_unapproved(&a).await;
    f.approve(1);
    // The core-owned client retries route loss once; lose both replies.
    f.basal.control(Control::DropReply);
    f.basal.control(Control::DropReply);
    f.reconcile(&a).await;
    let marker = f.row(&a).marker.unwrap();
    assert_eq!(f.row(&a).confirmed_version, None);
    assert_eq!(f.basal.instance("dark-wake", &a), Some((1, false)));
    let f = f.restart();
    f.recover().await;
    assert!(f.row(&a).marker.is_none());
    assert_eq!(f.row(&a).confirmed_version, Some(1));
    let calls = f.calls("flow.instance.ensure");
    assert_eq!(calls.len(), 3);
    assert!(calls
        .iter()
        .all(|r| r["params"]["generation"] == marker.generation));
    f.recover().await;
    assert_eq!(f.calls("flow.instance.ensure").len(), 3);
}

#[tokio::test]
async fn generation_conflict_resends_once_past_basal_and_converges() {
    let f = Fixture::new();
    let a = f.agent("alpha", Some(1), true);
    f.declare_unapproved(&a).await;
    f.approve(1);
    // Basal already holds this generation as a remove, as when a moved
    // agent's counter on this computer meets the number another computer used.
    f.basal.apply(json!({"method":"flow.instance.remove","params":{"package":"dark-wake","agent_id":a,"generation":1}})).unwrap();
    f.reconcile(&a).await;
    let generations: Vec<Value> = f
        .calls("flow.instance.ensure")
        .iter()
        .map(|c| c["params"]["generation"].clone())
        .collect();
    assert_eq!(generations, vec![json!(1), json!(2)]);
    let row = f.row(&a);
    assert_eq!(row.confirmed_version, Some(1));
    assert_eq!(row.last_error, None);
    assert!(row.marker.is_none());
    assert!(f.r.health_snapshot().is_empty());
    assert_eq!(f.basal.current("dark-wake", &a), Some(2));
}

#[tokio::test]
async fn moved_ensure_at_the_same_generation_lets_the_remove_through_after_one_resend() {
    let f = Fixture::new();
    let a = f.agent("alpha", Some(1), true);
    f.declare_unapproved(&a).await;
    f.approve(1);
    f.reconcile(&a).await;
    assert_eq!(f.row(&a).confirmed_version, Some(1));
    let next = f.row(&a).generation + 1;
    // Basal holds the number this computer uses next as an ensure, carried
    // over by the agent's move, while this computer now wants a remove.
    f.basal
        .apply(json!({"method":"flow.instance.ensure","params":{
        "package":"dark-wake","agent_id":a,"version":1,"generation":next}}))
        .unwrap();
    f.activate(&a, None);
    f.reconcile(&a).await;
    let generations: Vec<Value> = f
        .calls("flow.instance.remove")
        .iter()
        .map(|c| c["params"]["generation"].clone())
        .collect();
    assert_eq!(generations, vec![json!(next), json!(next + 1)]);
    let row = f.row(&a);
    assert_eq!(row.confirmed_version, None);
    assert_eq!(row.last_error, None);
    assert!(row.marker.is_none());
    assert!(f.r.health_snapshot().is_empty());
    f.recover().await;
    assert_eq!(f.calls("flow.instance.remove").len(), 2);
}

#[tokio::test]
async fn second_generation_conflict_parks_without_retry_and_publishes_health_snapshot() {
    let f = Fixture::new();
    let a = f.agent("alpha", Some(1), true);
    f.declare_unapproved(&a).await;
    f.approve(1);
    f.basal.control(Control::Refuse("generation_conflict"));
    f.basal.control(Control::Refuse("generation_conflict"));
    f.reconcile(&a).await;
    let row = f.row(&a);
    assert_eq!(row.last_error.as_deref(), Some("generation_conflict"));
    assert_eq!(row.marker.as_ref().map(|m| m.generation), Some(2));
    assert_eq!(
        f.r.health_snapshot(),
        vec![ParkedInstance {
            flow_id: row.flow_id,
            agent_id: a.clone(),
            generation: 2,
            reason: "generation_conflict".into()
        }]
    );
    let calls = f.calls("flow.instance.ensure").len();
    assert_eq!(calls, 2);
    f.reconcile(&a).await;
    f.recover().await;
    assert_eq!(f.calls("flow.instance.ensure").len(), calls);
    let f = f.restart();
    f.recover().await;
    assert_eq!(f.r.health_snapshot().len(), 1);
    assert_eq!(f.calls("flow.instance.ensure").len(), calls);
}

#[tokio::test]
async fn recovery_resends_a_conflict_an_older_build_parked() {
    let f = Fixture::new();
    let a = f.agent("alpha", Some(1), true);
    f.declare_unapproved(&a).await;
    f.approve(1);
    let marker =
        f.r.prepare(&a, PackageCardTrigger::Reconcile, now_ms(), false)
            .await
            .unwrap()
            .markers
            .pop()
            .unwrap();
    // Basal holds that number as a remove, and an older build parked the
    // ensure on the conflict without resending it.
    f.basal
        .apply(json!({"method":"flow.instance.remove","params":{
        "package":"dark-wake","agent_id":a,"generation":marker.generation}}))
        .unwrap();
    rusqlite::Connection::open(f.scratch.join("store.db"))
        .unwrap()
        .execute(
            "UPDATE flow_instance SET last_error='generation_conflict' WHERE flow_id=?1",
            [&marker.flow_id],
        )
        .unwrap();
    let f = f.restart();
    f.recover().await;
    assert!(f.r.health_snapshot().is_empty());
    let ensures = f.calls("flow.instance.ensure");
    assert_eq!(ensures.len(), 1);
    assert_eq!(ensures[0]["params"]["generation"], marker.generation + 1);
    let row = f.row(&a);
    assert_eq!(row.confirmed_version, Some(1));
    assert_eq!(row.last_error, None);
    assert!(row.marker.is_none());
    f.recover().await;
    assert_eq!(f.calls("flow.instance.ensure").len(), 1);
}

#[tokio::test]
async fn nonquiet_sweep_refreshes_the_health_projection_once() {
    let f = Fixture::new();
    let parked = f.agent("parked", Some(1), true);
    f.declare_unapproved(&parked).await;
    f.approve(1);
    // The ensure and its one resend both conflict, which parks the row.
    f.basal.control(Control::Refuse("generation_conflict"));
    f.basal.control(Control::Refuse("generation_conflict"));
    f.reconcile(&parked).await;
    let mut converged = Vec::new();
    for i in 0..3 {
        let agent = f.agent(&format!("converged-{i}"), Some(1), true);
        f.reconcile(&agent).await;
        assert_eq!(f.row(&agent).confirmed_version, Some(1));
        converged.push(agent);
    }
    let expected = f.r.health_snapshot();
    assert_eq!(expected.len(), 1);
    assert_eq!(expected[0].agent_id, parked);
    let reads = f.r.health_reads.load(Ordering::Relaxed);
    sweep(&f.r, now_ms()).await.unwrap();
    f.idle().await;
    assert_eq!(f.r.health_reads.load(Ordering::Relaxed) - reads, 1);
    assert_eq!(f.r.health_snapshot(), expected);

    let late = f.agent("late-conflict", Some(1), true);
    f.basal
        .apply(json!({"method":"flow.instance.remove","params":{
            "package":"dark-wake","agent_id":late,"generation":1,
        }}))
        .unwrap();
    let pause = Arc::new(Pause::default());
    f.basal.control(Control::PauseBefore(pause.clone()));
    // The paused ensure conflicts with that remove; its one resend conflicts too.
    f.basal.control(Control::Refuse("generation_conflict"));
    f.r.reconcile_agent(&late, PackageCardTrigger::Reconcile, now_ms(), false)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), pause.entered.notified())
        .await
        .expect("no instance call to release during the sweep");
    let lock = f.r.agent_lock(&converged[0]);
    let held = lock.lock().await;
    let mut pass = Box::pin(sweep(&f.r, now_ms()));
    assert!(futures_util::poll!(&mut pass).is_pending());
    pause.release.notify_one();
    f.idle().await;
    assert_eq!(
        f.r.health_snapshot().len(),
        2,
        "reply publishes during the sweep"
    );
    drop(held);
    pass.await.unwrap();
    assert_eq!(
        f.r.health_snapshot().len(),
        2,
        "sweep retains the newly parked row"
    );

    f.activate(&parked, None);
    let retired = f.row(&parked).flow_id;
    f.r.store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE flow_instance SET removed_at_ms=?2, marker_op=NULL, marker_version=NULL,
                     marker_generation=NULL, last_error=NULL WHERE flow_id=?1",
                rusqlite::params![retired, now_ms()],
            )
        })
        .unwrap();
    f.recover().await;
    let remaining = f.r.health_snapshot();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].agent_id, late);
}

#[tokio::test]
async fn stale_generation_above_marker_drops_it_without_immediate_corrective_call() {
    let f = Fixture::new();
    let a = f.agent("alpha", Some(1), true);
    f.declare_unapproved(&a).await;
    f.approve(1);
    f.basal.apply(json!({"method":"flow.instance.remove","params":{"package":"dark-wake","agent_id":a,"generation":7}})).unwrap();
    f.reconcile(&a).await;
    assert_eq!(f.row(&a).generation, 7);
    assert!(f.row(&a).marker.is_none());
    assert_eq!(f.row(&a).confirmed_version, None);
    assert_eq!(f.calls("flow.instance.ensure").len(), 1);
    f.recover().await;
    assert_eq!(f.row(&a).generation, 8);
    assert_eq!(f.row(&a).confirmed_version, Some(1));
}

#[tokio::test]
async fn package_unknown_flags_reregistration_preserves_approval_and_recovers() {
    let mut f = Fixture::new();
    let a = f.agent("alpha", Some(1), true);
    f.declare_unapproved(&a).await;
    f.approve(1);
    let card =
        f.r.store
            .flow_package("dark-wake", 1)
            .unwrap()
            .unwrap()
            .elicitation_id;
    // Basal lost its registrations; core still has the matching approved bytes.
    f.basal = Arc::new(Basal::default());
    f.basal.agent(&a);
    let client = Arc::new(BasalCoreClient::new(Arc::new(Dialer(f.basal.clone()))));
    f.r = FlowReconciler::new(
        f.r.store.clone(),
        client,
        Arc::new(FixedFlowCatalog::basal_approvals()),
    );
    f.reconcile(&a).await;
    let row = f.row(&a);
    assert_eq!(row.last_error.as_deref(), Some("package_unknown"));
    assert!(row.marker.is_none());
    assert!(
        f.r.store
            .flow_package("dark-wake", 1)
            .unwrap()
            .unwrap()
            .needs_registration
    );
    f.recover().await;
    let package = f.r.store.flow_package("dark-wake", 1).unwrap().unwrap();
    assert!(!package.needs_registration);
    assert_eq!(package.approval_state, PackageApprovalState::Approved);
    assert_eq!(package.elicitation_id, card);
    assert_eq!(f.row(&a).confirmed_version, Some(1));
    assert_eq!(f.row(&a).generation, row.generation + 1);
    assert_eq!(f.calls("package.register").len(), 1);
    assert!(f.calls("package.get").is_empty());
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
    f.r.store
        .set_flow_instance_override(
            &f.row(&pinned).flow_id,
            InstanceOverride::PinVersion(1),
            now_ms(),
        )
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
async fn terminal_commit_during_package_resolution_cannot_send_an_old_ensure() {
    let f = Fixture::new();
    let a = f.agent("alpha", Some(1), true);
    let pause = Arc::new(Pause::default());
    f.basal.control(Control::PauseReply(pause.clone()));
    first_serve(&f.r, &a).unwrap();
    pause.entered.notified().await;
    f.r.store.dispose_agent(&a, now_ms()).unwrap();
    pause.release.notify_one();
    f.idle().await;
    assert!(f.calls("flow.instance.ensure").is_empty());
    assert!(f.r.store.flow_instances(Some(&a)).unwrap().is_empty());
}

#[test]
fn decision_table_precedence_covers_all_five_cases() {
    let row = FlowInstanceRow {
        flow_id: "id".into(),
        package: "dark-wake".into(),
        agent_id: "agent".into(),
        declared_version: Some(2),
        confirmed_version: Some(1),
        pin_version: Some(1),
        disabled: true,
        recorded_conflict: None,
        generation: 1,
        marker: None,
        admitted_versions: vec![1],
        removed_at_ms: None,
        last_error: None,
        updated_at_ms: 0,
    };
    assert_eq!(
        decide(
            false,
            &row,
            Some(1),
            true,
            true,
            Some(PackageApprovalState::Approved),
            "approved".into()
        ),
        Target::Removed
    );
    let mut row = row;
    row.disabled = false;
    assert_eq!(
        decide(
            false,
            &row,
            Some(2),
            true,
            true,
            Some(PackageApprovalState::Approved),
            "approved".into()
        ),
        Target::Version(2)
    );
    assert_eq!(
        decide(
            false,
            &row,
            Some(2),
            false,
            true,
            Some(PackageApprovalState::Revoked),
            "revoked".into()
        ),
        Target::Pending("revoked".into())
    );
    row.confirmed_version = None;
    assert_eq!(
        decide(
            false,
            &row,
            Some(2),
            false,
            false,
            None,
            "unregistered".into()
        ),
        Target::Pending("unregistered".into())
    );
    assert_eq!(
        decide(
            false,
            &row,
            Some(2),
            false,
            false,
            Some(PackageApprovalState::Declined),
            "declined".into()
        ),
        Target::Removed
    );
    row.confirmed_version = Some(1);
    assert_eq!(
        decide(
            false,
            &row,
            Some(2),
            false,
            false,
            Some(PackageApprovalState::Pending),
            "pending".into()
        ),
        Target::Removed
    );
    row.recorded_conflict = Some("package_version_conflict:project".into());
    assert_eq!(
        decide(
            false,
            &row,
            Some(2),
            true,
            true,
            Some(PackageApprovalState::Approved),
            "approved".into()
        ),
        Target::Removed
    );
}

#[tokio::test]
async fn steady_state_sweeps_do_not_write_and_second_is_skipped() {
    let f = Fixture::new();
    let agent = f.agent("settled", Some(1), true);
    f.installed(&agent).await;
    let row = f.row(&agent);
    let watermark = f.r.store.flow_recovery_high_water_mark().unwrap();
    let observer = rusqlite::Connection::open(f.scratch.join("store.db")).unwrap();
    // A second connection's data_version changes on any committed database
    // write, including scope updates, even when no Basal call is made.
    let data_version = || {
        observer
            .query_row("PRAGMA data_version", [], |r| r.get::<_, i64>(0))
            .unwrap()
    };
    let before = data_version();
    let aggregate_reads =
        prefrontal_core_store::flow_instance::flow_recovery_aggregate_reads_on_this_thread;
    for pass in 1..=2 {
        let reads_before = aggregate_reads();
        sweep(&f.r, row.updated_at_ms + pass * 1_000_000)
            .await
            .unwrap();
        if pass == 2 {
            assert_eq!(
                aggregate_reads() - reads_before,
                0,
                "an unchanged tick must not repeat the recovery aggregates"
            );
        }
        f.idle().await;
        assert_eq!(
            data_version(),
            before,
            "steady-state sweep {pass} wrote to the database"
        );
        assert_eq!(f.row(&agent), row);
        assert_eq!(
            f.r.store.flow_recovery_high_water_mark().unwrap(),
            watermark
        );
    }
    assert_eq!(
        f.r.recovery_scans_run
            .load(std::sync::atomic::Ordering::SeqCst),
        1
    );
    assert_eq!(
        f.r.recovery_scans_skipped
            .load(std::sync::atomic::Ordering::SeqCst),
        1
    );
}

#[tokio::test]
async fn embedded_templates_for_32_agents_have_no_persona_instances_or_sweep_writes() {
    let f = Fixture::new();
    let packages = [
        ("docs-proposals", 2),
        ("github-ci-watch", 2),
        ("github-commit-ci", 1),
        ("github-repo-events", 1),
        ("remind-at", 5),
        ("review-findings", 1),
        ("watch-file", 4),
        ("watch-git", 4),
        ("watch-github", 5),
    ];
    let flows: Vec<_> = packages.iter().map(|(package, version)| json!({"package":package,"version":version,"winning_tier":"registry"})).collect();
    for n in 0..32 {
        let agent = f.agent(&format!("templates-{n}"), None, true);
        f.activate_flows(&agent, flows.clone());
        f.reconcile(&agent).await;
    }
    for (package, version) in packages {
        f.register_embedded(package, version);
        assert!(f
            .r
            .store
            .flow_package(package, version)
            .unwrap()
            .unwrap()
            .is_template());
        f.approve_package(package, version);
    }
    assert!(f.r.store.flow_instances(None).unwrap().is_empty());
    assert_eq!(f.r.store.flow_recovery_unconverged_count().unwrap(), 0);
    let observer = rusqlite::Connection::open(f.scratch.join("store.db")).unwrap();
    let data_version = || {
        observer
            .query_row("PRAGMA data_version", [], |r| r.get::<_, i64>(0))
            .unwrap()
    };
    let before = data_version();
    f.recover().await;
    assert_eq!(data_version(), before);
    f.recover().await;
    assert_eq!(data_version(), before);
    assert!(f.r.store.flow_instances(None).unwrap().is_empty());
    assert!(f.calls("flow.instance.ensure").is_empty());
    assert!(f.calls("flow.instance.remove").is_empty());
    assert_eq!(
        f.r.recovery_scans_run
            .load(std::sync::atomic::Ordering::SeqCst),
        1
    );
    assert_eq!(
        f.r.recovery_scans_skipped
            .load(std::sync::atomic::Ordering::SeqCst),
        1
    );
}

fn activate_bound_template(f: &Fixture, agent: &str, version: u64) {
    f.register_embedded("docs-proposals", version as i64);
    f.activate_flows(agent, vec![docs_proposals(version)]);
}

fn docs_proposals(version: u64) -> Value {
    json!({"package":"docs-proposals","version":version,"winning_tier":"registry",
        "instance":{"params":{"project_id":"$project_id"}}})
}

fn record_template_instance(
    f: &Fixture,
    agent: &str,
    template: &str,
    now: i64,
) -> prefrontal_core_store::flow_templates::InstanceRecord {
    use prefrontal_core_store::flow_templates::{InstanceEvent, InstanceRecord};

    f.basal.template_now.store(now, Ordering::SeqCst);
    let mut params = json!({"template":template,"agent_id":agent,
        "params":{"project_id":"pj-proposals"},"expires_in":"365d"});
    if template == "docs-proposals" {
        f.register_embedded(template, 3);
        params["version"] = json!(3);
    } else {
        f.basal.install_catalog_template(template, 3);
    }
    let reply = f
        .basal
        .apply(json!({"method":"flow.instantiate","params":params}))
        .unwrap();
    let record = InstanceRecord {
        flow_id: reply["flow_id"].as_str().unwrap().into(),
        template: template.into(),
        version: 3,
        agent_id: agent.into(),
        expires_at: reply["expires_at"].as_i64().unwrap(),
        seq: 1,
        next_fire_at_ms: None,
        fire_is_due: false,
        params: Some(reply["params"].clone()),
    };
    f.r.store
        .flow_template_apply_event(InstanceEvent::Created, &record, now)
        .unwrap();
    record
}

fn catalog_proposals_state(
    f: &Fixture,
    agent: &str,
    desired: &str,
    last: &str,
    copy: Option<&str>,
) {
    let db = rusqlite::Connection::open(f.scratch.join("store.db")).unwrap();
    let package = "@cortexkit/flow-docs-proposals";
    db.execute(
        "INSERT INTO agent_catalog_flow_desired(agent_id,package,desired,generation,answered,last_state)
         VALUES (?1,?2,?3,1,1,?4)",
        (agent, package, desired, last),
    )
    .unwrap();
    if let Some(copy) = copy {
        db.execute(
            "INSERT INTO agent_catalog_flow_copy(agent_id,package,seq,state) VALUES (?1,?2,1,?3)",
            (agent, "cortexkit--flow-docs-proposals", copy),
        )
        .unwrap();
    }
}

#[tokio::test]
async fn superseded_proposals_end_once_even_if_the_lifecycle_event_is_late() {
    use prefrontal_core_store::flow_templates::InstanceEvent;

    let f = Fixture::new();
    let agent = f.agent("proposals", None, true);
    let now = now_ms();
    let mut old = record_template_instance(&f, &agent, "docs-proposals", now);
    let replacement = record_template_instance(&f, &agent, "cortexkit--flow-docs-proposals", now);
    sweep_templates_at(&f, now).await;
    assert!(!f.r.template_work_due(now + 1).unwrap());

    catalog_proposals_state(&f, &agent, "on", "ensured", Some("ensured"));
    assert!(f.r.template_work_due(now + 1).unwrap());
    sweep_templates_at(&f, now + 1).await;
    assert_eq!(f.calls("flow.instance.end").len(), 1);
    assert_eq!(
        f.calls("flow.instance.end")[0]["params"]["flow_id"],
        old.flow_id
    );
    assert!(!f.r.template_work_due(now + 2).unwrap());
    let skipped = f.r.recovery_scans_skipped.load(Ordering::SeqCst);
    sweep_templates_at(&f, now + 2).await;
    assert_eq!(
        f.r.recovery_scans_skipped.load(Ordering::SeqCst),
        skipped + 1
    );
    assert_eq!(f.calls("flow.instance.end").len(), 1);

    old.seq += 1;
    f.r.store
        .flow_template_apply_event(InstanceEvent::Ended, &old, now + 3)
        .unwrap();
    for (record, state) in [(old, "ended"), (replacement, "live")] {
        assert_eq!(
            f.r.store
                .flow_template_instance(&record.flow_id)
                .unwrap()
                .unwrap()
                .state,
            state,
        );
    }
    sweep_templates_at(&f, now + 3).await;
    assert!(!f.r.template_work_due(now + 4).unwrap());
    sweep_templates_at(&f, now + 4).await;
    assert_eq!(f.calls("flow.instance.end").len(), 1);
}

#[tokio::test]
async fn superseded_proposals_require_both_catalog_confirmations_for_the_same_agent() {
    let f = Fixture::new();
    let now = now_ms();
    let cases = [
        ("pending-desired", "on", "pending", Some("ensured")),
        ("pending-copy", "on", "ensured", Some("pending")),
        ("declined-desired", "on", "declined", Some("ensured")),
        ("declined-copy", "on", "ensured", Some("declined")),
        ("off", "off", "ensured", Some("ensured")),
        ("not-installed", "on", "ensured", Some("not_installed")),
        ("missing-copy", "on", "ensured", None),
    ];
    for (name, desired, last, copy) in cases {
        let agent = f.agent(name, None, true);
        record_template_instance(&f, &agent, "docs-proposals", now);
        catalog_proposals_state(&f, &agent, desired, last, copy);
    }
    let missing = f.agent("missing-desired", None, true);
    record_template_instance(&f, &missing, "docs-proposals", now);
    let other = f.agent("different-template", None, true);
    record_template_instance(&f, &other, "watch-git", now);
    catalog_proposals_state(&f, &other, "on", "ensured", Some("ensured"));

    assert!(!f.r.template_work_due(now).unwrap());
    sweep_templates_at(&f, now).await;
    assert!(f.calls("flow.instance.end").is_empty());
}

#[tokio::test]
async fn superseded_proposals_stay_if_the_active_persona_still_lists_the_template() {
    let f = Fixture::new();
    let agent = f.agent("keeps-proposals", None, true);
    let now = now_ms();
    record_template_instance(&f, &agent, "docs-proposals", now);
    f.activate_flows(&agent, vec![docs_proposals(3)]);
    catalog_proposals_state(&f, &agent, "on", "ensured", Some("ensured"));

    assert!(!f.r.template_work_due(now).unwrap());
    sweep_templates_at(&f, now).await;
    assert!(f.calls("flow.instance.end").is_empty());
}

#[tokio::test]
async fn superseded_proposals_record_an_end_from_the_existing_owned_binding_path() {
    use prefrontal_core_store::persona_flow_binding::PersonaFlowBinding;

    let f = Fixture::new();
    let agent = f.agent("proposals", None, true);
    let now = now_ms();
    let old = record_template_instance(&f, &agent, "docs-proposals", now);
    f.r.store
        .settle_persona_flow_binding(
            &agent,
            &PersonaFlowBinding {
                package: old.template,
                version: old.version,
                project_id: "pj-proposals".into(),
                params: serde_json::from_value(old.params.unwrap()).unwrap(),
                flow_id: old.flow_id.clone(),
                expires_at_ms: old.expires_at,
                owned: true,
            },
            now,
        )
        .unwrap();
    catalog_proposals_state(&f, &agent, "on", "ensured", Some("ensured"));

    assert!(!f.r.template_work_due(now).unwrap());
    sweep_templates_at(&f, now).await;
    assert_eq!(f.calls("flow.instance.end").len(), 1);
    assert_eq!(
        f.calls("flow.instance.end")[0]["params"]["flow_id"],
        old.flow_id
    );
    assert!(!f.r.template_work_due(now + 1).unwrap());
    sweep_templates_at(&f, now + 1).await;
    assert_eq!(f.calls("flow.instance.end").len(), 1);
}

#[tokio::test]
async fn superseded_proposals_end_for_a_deleted_agent_without_a_replacement() {
    let f = Fixture::new();
    let agent = f.agent("deleted-proposals", None, true);
    let now = now_ms();
    let old = record_template_instance(&f, &agent, "docs-proposals", now);
    record_template_instance(&f, &agent, "watch-git", now);
    f.r.store.dispose_agent(&agent, now + 1).unwrap();

    assert!(f.r.template_work_due(now + 1).unwrap());
    sweep_templates_at(&f, now + 1).await;
    assert_eq!(f.calls("flow.instance.end").len(), 1);
    assert_eq!(
        f.calls("flow.instance.end")[0]["params"]["flow_id"],
        old.flow_id
    );
}

#[tokio::test]
async fn superseded_proposals_treat_not_found_as_acknowledged_until_snapshot_or_hourly_retry() {
    use prefrontal_core_store::flow_templates::{InstanceEvent, InstanceRecord};

    let f = Fixture::new();
    let agent = f.agent("not-found-proposals", None, true);
    let now = now_ms();
    let old = InstanceRecord {
        flow_id: "missing-proposals-instance".into(),
        template: "docs-proposals".into(),
        agent_id: agent.clone(),
        version: 3,
        expires_at: now + 365 * 86_400_000,
        seq: 1,
        next_fire_at_ms: None,
        fire_is_due: false,
        params: None,
    };
    f.r.store
        .flow_template_apply_event(InstanceEvent::Created, &old, now)
        .unwrap();
    catalog_proposals_state(&f, &agent, "on", "ensured", Some("ensured"));

    sweep_templates_at(&f, now).await;
    assert_eq!(f.calls("flow.instance.end").len(), 1);
    let hour = 60 * 60 * 1000;
    assert!(!f.r.template_work_due(now + hour - 1).unwrap());
    sweep_templates_at(&f, now + hour - 1).await;
    assert_eq!(f.calls("flow.instance.end").len(), 1);
    assert!(f.r.template_work_due(now + hour).unwrap());
    sweep_templates_at(&f, now + hour).await;
    assert_eq!(f.calls("flow.instance.end").len(), 2);

    f.r.store
        .flow_template_snapshot(&[], now + hour + 1)
        .unwrap();
    assert_eq!(
        f.r.store
            .flow_template_instance(&old.flow_id)
            .unwrap()
            .unwrap()
            .state,
        "ended"
    );
    assert!(!f.r.template_work_due(now + 2 * hour).unwrap());
}

#[tokio::test]
async fn superseded_proposals_back_off_after_an_uncertain_end_and_other_agents_continue() {
    let f = Fixture::new();
    let now = now_ms();
    let old_ids: BTreeSet<_> = ["proposals-a", "proposals-b"]
        .map(|name| {
            let agent = f.agent(name, None, true);
            catalog_proposals_state(&f, &agent, "on", "ensured", Some("ensured"));
            record_template_instance(&f, &agent, "docs-proposals", now).flow_id
        })
        .into_iter()
        .collect();
    f.basal.control(Control::DropReply);
    let failure = sweep(&f.r, now).await.unwrap_err();
    assert!(failure.message.contains("OutcomeUnknown"));
    let calls = f.calls("flow.instance.end");
    assert_eq!(
        calls.len(),
        2,
        "the other agent still converges in this pass"
    );
    assert_eq!(
        calls
            .iter()
            .map(|call| call["params"]["flow_id"].as_str().unwrap().to_owned())
            .collect::<BTreeSet<_>>(),
        old_ids
    );

    assert!(!f.r.template_work_due(now + 1_999).unwrap());
    sweep_templates_at(&f, now + 1_999).await;
    assert_eq!(f.calls("flow.instance.end"), calls);
    assert!(f.r.template_work_due(now + 2_000).unwrap());
    sweep_templates_at(&f, now + 2_000).await;
    let retried = f.calls("flow.instance.end");
    assert_eq!(retried.len(), 3);
    assert_eq!(retried[2], calls[0]);
    assert!(!f.r.template_work_due(now + 2_001).unwrap());
}

#[tokio::test]
async fn persona_flow_supersedes_once_and_starts_the_catalog_copy_before_ending_the_old_one() {
    let f = Fixture::new();
    let agent = f.agent("template-move", None, true);
    let now = now_ms();
    f.basal.observe_catalog_templates();
    activate_bound_template(&f, &agent, 2);
    f.approve_package("docs-proposals", 2);
    sweep_templates_at(&f, now).await;
    let old =
        f.r.store
            .persona_flow_bindings(&agent)
            .unwrap()
            .pop()
            .unwrap();
    assert_eq!(old.package, "docs-proposals");
    assert_eq!(f.calls("package.supersede").len(), 1);
    f.reconcile(&agent).await;
    assert_eq!(
        f.calls("package.supersede").len(),
        1,
        "not-installed probes are bounded"
    );

    f.basal
        .install_catalog_template("cortexkit--flow-docs-proposals", 7);
    assert!(!f.r.template_work_due(now + 3_600_000 - 1).unwrap());
    assert!(f.r.template_work_due(now + 3_600_000).unwrap());
    sweep_templates_at(&f, now + 3_600_000).await;
    let new =
        f.r.store
            .persona_flow_bindings(&agent)
            .unwrap()
            .pop()
            .unwrap();
    assert_eq!(new.package, "cortexkit--flow-docs-proposals");
    assert_eq!(new.version, 7);
    assert_eq!(new.params, old.params);
    assert_eq!(
        new.params.get("project_id"),
        Some(&json!("pj-template-move"))
    );
    let calls = f.basal.sends.lock().unwrap().clone();
    let created = calls
        .iter()
        .position(|call| {
            call["method"] == "flow.instantiate" && call["params"]["template"] == new.package
        })
        .unwrap();
    let ended = calls
        .iter()
        .position(|call| {
            call["method"] == "flow.instance.end" && call["params"]["flow_id"] == old.flow_id
        })
        .unwrap();
    assert!(created < ended);
    assert!(calls[created]["params"].get("version").is_none());

    let f = f.restart_with_fresh_client();
    f.basal.sends.lock().unwrap().clear();
    f.reconcile(&agent).await;
    assert!(f.calls("package.supersede").is_empty());
    assert!(f.calls("package.register").is_empty());
    assert!(f.calls("flow.instantiate").is_empty());
    assert_eq!(f.r.store.persona_flow_bindings(&agent).unwrap().len(), 1);
}

#[tokio::test]
async fn persona_flow_on_a_clean_computer_skips_legacy_registration_when_the_catalog_template_exists(
) {
    let f = Fixture::new();
    let agent = f.agent("clean-template-host", None, true);
    f.basal
        .install_catalog_template("cortexkit--flow-docs-proposals", 7);
    f.activate_flows(&agent, vec![docs_proposals(2)]);
    sweep_templates_at(&f, now_ms()).await;
    assert_eq!(f.calls("package.supersede").len(), 1);
    assert!(f.calls("package.register").is_empty());
    let requests = f.calls("flow.instantiate");
    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0]["params"]["template"],
        "cortexkit--flow-docs-proposals"
    );
}

#[tokio::test]
async fn persona_flow_retries_a_moved_template_with_the_same_repo_and_records_its_binding() {
    let f = Fixture::new();
    let agent = f.agent("template-race", None, true);
    let now = now_ms();
    f.basal.observe_catalog_templates();
    f.register_embedded("github-ci-watch", 3);
    f.activate_flows(
        &agent,
        vec![json!({"package":"github-ci-watch", "version":3,
        "winning_tier":"registry", "instance":{"params":{"repo":"owner/first"}}})],
    );
    sweep_templates_at(&f, now).await;

    let by = "cortexkit--flow-github-ci-watch";
    f.basal.install_catalog_template(by, 9);
    f.basal
        .apply(json!({"method":"package.supersede",
        "params":{"package":"github-ci-watch", "by":by}}))
        .unwrap();
    f.basal.sends.lock().unwrap().clear();
    let next = f.agent("template-race-next", None, true);
    f.activate_flows(
        &next,
        vec![json!({"package":"github-ci-watch", "version":3,
        "winning_tier":"registry", "instance":{"params":{"repo":"owner/second"}}})],
    );
    f.r.reconcile_agent_in_pass(
        &next,
        PackageCardTrigger::Reconcile,
        now + 1,
        AgentPass::Sweep,
    )
    .await
    .unwrap();

    assert!(
        f.calls("package.supersede").is_empty(),
        "the probe has not yet retried"
    );
    let calls = f.calls("flow.instantiate");
    assert_eq!(calls.len(), 2);
    assert_eq!(
        calls[0]["params"],
        json!({"template":"github-ci-watch", "version":3,
        "agent_id":next, "params":{"repo":"owner/second"}, "expires_in":"365d"})
    );
    assert_eq!(
        calls[1]["params"],
        json!({"template":by,
        "agent_id":next, "params":{"repo":"owner/second"}, "expires_in":"365d"})
    );
    assert_eq!(
        f.r.store.persona_flow_bindings(&next).unwrap()[0].package,
        by
    );
    assert_eq!(
        f.r.store
            .builtin_flow_replacement("github-ci-watch")
            .unwrap()
            .as_deref(),
        Some(by)
    );
}

// A daemon restart starts prefrontal while Basal is still opening its store.
// Basal's transient answer to the supersede probe must not hold a built-in
// template for an hour once Basal serves again.
#[tokio::test]
async fn a_warming_basal_supersede_refusal_does_not_hold_templates_for_an_hour() {
    let f = Fixture::new();
    f.basal.observe_catalog_templates();
    let now = now_ms();
    f.basal.control(Control::Refuse("module_warming"));
    let warming =
        f.r.basal
            .supersede_probes
            .replacement(&f.r.store, &f.r.basal, "docs-proposals", now)
            .await;
    assert!(
        warming
            .as_ref()
            .is_err_and(|error| error.contains("module_warming")),
        "{warming:?}"
    );

    // Basal serves a minute later. The declared version isn't registered yet,
    // so only a new probe lets the agent get its template instance.
    let agent = f.agent("warming-probe", None, true);
    f.activate_flows(&agent, vec![docs_proposals(3)]);
    f.r.reconcile_agent(&agent, PackageCardTrigger::Flush, now + 60_000, false)
        .await
        .unwrap();
    f.idle().await;
    let bindings = f.r.store.persona_flow_bindings(&agent).unwrap();
    assert_eq!(
        bindings.len(),
        1,
        "the warming refusal still holds the template"
    );
    assert_eq!(bindings[0].version, 3);
    assert_eq!(f.calls("package.supersede").len(), 2);
}

// The probe only decides whether to move to the catalog copy. While Basal
// can't answer it, a version the store already registered keeps resolving.
#[tokio::test]
async fn a_failed_supersede_probe_keeps_a_registered_template_version_resolving() {
    let f = Fixture::new();
    f.basal.observe_catalog_templates();
    f.register_embedded("docs-proposals", 2);
    f.approve_package("docs-proposals", 2);
    let now = now_ms();
    f.basal.control(Control::Refuse("module_warming"));
    assert!(f
        .r
        .basal
        .supersede_probes
        .replacement(&f.r.store, &f.r.basal, "docs-proposals", now)
        .await
        .is_err());

    let agent = f.agent("failed-probe", None, true);
    f.activate_flows(&agent, vec![docs_proposals(2)]);
    f.r.reconcile_agent(&agent, PackageCardTrigger::Flush, now, false)
        .await
        .unwrap();
    f.idle().await;
    let bindings = f.r.store.persona_flow_bindings(&agent).unwrap();
    assert_eq!(
        bindings.len(),
        1,
        "the failed probe refused a registered version"
    );
    assert_eq!(bindings[0].version, 2);
    assert_eq!(
        f.calls("package.supersede").len(),
        1,
        "the failed probe waits for its retry time"
    );
}

// Basal restarting during the hourly re-probe must neither change how
// references resolve nor force a full recovery pass.
#[tokio::test]
async fn a_failed_hourly_supersede_probe_keeps_the_last_answer() {
    let f = Fixture::new();
    f.basal.observe_catalog_templates();
    let probes = &f.r.basal.supersede_probes;
    let now = now_ms();
    assert_eq!(
        probes
            .replacement(&f.r.store, &f.r.basal, "docs-proposals", now)
            .await,
        Ok(None)
    );

    let hour = now + 60 * 60 * 1_000;
    f.basal.control(Control::Refuse("module_warming"));
    assert!(
        !probes.refresh_due(&f.r.store, &f.r.basal, hour).await,
        "a failed probe is not a change"
    );
    assert_eq!(
        probes
            .replacement(&f.r.store, &f.r.basal, "docs-proposals", hour + 1_000)
            .await,
        Ok(None)
    );
    assert_eq!(f.calls("package.supersede").len(), 2);

    assert!(!probes.due(hour + 1_000));
    assert!(probes.due(hour + 30_000));
    assert!(
        !probes
            .refresh_due(&f.r.store, &f.r.basal, hour + 30_000)
            .await
    );
    assert_eq!(f.calls("package.supersede").len(), 3);
}

#[tokio::test]
async fn workspace_activation_keeps_confirmed_board_tidy_with_pending_local_approval() {
    use crate::persona::revision::{SourceLayerDigest, SourceLayerKind};

    let f = Fixture::new();
    let agent = f.agent("workspace-layer", None, true);
    let role = "swe-head";
    f.r.store
        .set_agent_persona_ref(&agent, Some(role), now_ms())
        .unwrap();
    let board = json!({"package":"board-tidy","version":9,"winning_tier":"registry"});
    f.activate_flows(&agent, vec![board.clone()]);
    f.reconcile(&agent).await;
    let (version, removed) = f.basal.instance("board-tidy", &agent).unwrap();
    assert!(!removed);
    assert_eq!(
        f.r.store
            .flow_package("board-tidy", version as i64)
            .unwrap()
            .unwrap()
            .approval_state,
        PackageApprovalState::Pending
    );

    f.activate_flows_with_layers(
        &agent,
        vec![
            board,
            json!({"package":"dark-wake","version":1,"winning_tier":"workspace"}),
        ],
        vec![
            crate::flow_package_resolve::embedded_swe_head_test_layer(),
            SourceLayerDigest {
                tier: "workspace".into(),
                logical_path: "workspaces/ws-reconcile/personas/swe-head".into(),
                sha256: "23".repeat(32),
                source_kind: Some(SourceLayerKind::Filesystem),
            },
        ],
    );
    let summary = f.r.queue_agent(&agent, PackageCardTrigger::Flush).unwrap();
    let board = summary
        .iter()
        .find(|flow| flow.package == "board-tidy")
        .unwrap();
    assert_eq!(board.action, FlowAction::Keep);
    f.idle().await;
    assert!(f.calls("flow.instance.remove").is_empty());
    assert_eq!(
        f.basal.instance("board-tidy", &agent),
        Some((version, false))
    );
}

fn docs_proposals_active(f: &Fixture, version: u32) {
    f.r.version_changed(&crate::flow_approvals::VersionChange {
        kind: crate::flow_approvals::VersionKind::Package,
        flow_id: "docs-proposals".into(),
        version,
        code_hash: f
            .r
            .store
            .flow_package("docs-proposals", i64::from(version))
            .unwrap()
            .unwrap()
            .code_hash,
        install_id: "package-install".into(),
        state: crate::flow_approvals::VersionState::Active,
        at_ms: now_ms(),
        seq: 1,
    })
    .unwrap();
}

fn set_agent_project(f: &Fixture, agent: &str, project: Option<&str>) {
    rusqlite::Connection::open(f.scratch.join("store.db"))
        .unwrap()
        .execute(
            "UPDATE agent SET project_id=?1,
                role=CASE WHEN ?1 IS NULL THEN 'workspace_head' ELSE 'head' END,
                workspace_id=CASE WHEN ?1 IS NULL THEN 'ws-reconcile' ELSE NULL END
             WHERE agent_id=?2",
            rusqlite::params![project, agent],
        )
        .unwrap();
    assert_eq!(
        f.r.target(agent).unwrap().unwrap().project_id.as_deref(),
        project
    );
}

async fn sweep_templates_at(f: &Fixture, now: i64) {
    f.basal
        .template_now
        .store(now, std::sync::atomic::Ordering::SeqCst);
    sweep(&f.r, now).await.unwrap();
}

#[tokio::test]
async fn pending_template_versions_share_each_probe_and_resume_on_package_approval() {
    use crate::persona::revision::{SourceLayerDigest, SourceLayerKind};

    let f = Fixture::new();
    let now = now_ms();
    let agents: Vec<_> = (0..8)
        .map(|i| {
            let agent = f.agent(&format!("pending-{i}"), None, true);
            let role = "swe-head";
            let version = 1 + i % 2;
            f.r.store
                .set_agent_persona_ref(&agent, Some(role), now)
                .unwrap();
            f.activate_flows_with_layers(
                &agent,
                vec![
                    docs_proposals(version),
                    json!({"package":"dark-wake","version":1,"winning_tier":"project"}),
                ],
                vec![SourceLayerDigest {
                    tier: "registry".into(),
                    logical_path: format!("personas/{role}"),
                    sha256: "embedded".into(),
                    source_kind: Some(SourceLayerKind::Embedded),
                }],
            );
            (agent, version)
        })
        .collect();
    let registrations = |version| {
        f.calls("package.register")
            .into_iter()
            .filter(|call| {
                let manifest: Value =
                    serde_json::from_str(call["params"]["manifest"].as_str().unwrap()).unwrap();
                manifest["id"] == "docs-proposals" && manifest["version"] == version
            })
            .count()
    };
    let instantiations = |version| {
        f.calls("flow.instantiate")
            .into_iter()
            .filter(|call| call["params"]["version"] == version)
            .count()
    };

    for result in futures_util::future::join_all(agents.iter().map(|(agent, _)| {
        f.r.reconcile_agent(agent, PackageCardTrigger::FirstServe, now, false)
    }))
    .await
    {
        result.unwrap();
    }
    f.idle().await;
    for (agent, _) in &agents {
        assert_eq!(f.row(agent).confirmed_version, Some(1));
        assert!(f.r.store.persona_flow_bindings(agent).unwrap().is_empty());
    }
    assert_eq!(f.calls("flow.instance.ensure").len(), agents.len());
    for version in [1_u64, 2] {
        assert_eq!(registrations(version), 1);
        assert_eq!(instantiations(version), 1);
    }

    for elapsed in [2_000, 256_000, 900_000] {
        sweep_templates_at(&f, now + elapsed).await;
    }
    assert!(f.r.retries_due(i64::MAX).is_empty());
    for version in [1_u64, 2] {
        assert_eq!(registrations(version), 1);
        assert_eq!(instantiations(version), 1);
    }
    assert!(f.calls("flow.install_status").is_empty());

    f.basal.set_package_pending("docs-proposals", 1, false);
    docs_proposals_active(&f, 1);
    f.idle().await;
    assert_eq!(instantiations(1), 5);
    assert!(
        registrations(1) > 1,
        "approval must release the registration wait"
    );
    assert_eq!(instantiations(2), 1);
    assert_eq!(registrations(2), 1);
    for (agent, version) in &agents {
        let rows = f.r.store.persona_flow_bindings(agent).unwrap();
        assert_eq!(
            rows.first().map(|row| row.version),
            (*version == 1).then_some(1)
        );
    }
    let after_approval = registrations(1);
    docs_proposals_active(&f, 1);
    f.idle().await;
    assert_eq!(instantiations(1), 5);
    assert_eq!(registrations(1), after_approval);
    assert_eq!(f.calls("flow.instance.ensure").len(), agents.len());
}

#[tokio::test]
async fn pending_template_decline_is_read_hourly_and_refuses_that_version_after_restart() {
    let f = Fixture::new();
    let now = now_ms();
    let hour = 3_600_000;
    for name in ["alpha", "beta"] {
        let agent = f.agent(name, None, true);
        activate_bound_template(&f, &agent, 2);
        f.r.reconcile_agent(&agent, PackageCardTrigger::Reconcile, now, false)
            .await
            .unwrap();
    }
    sweep_templates_at(&f, now + hour - 1).await;
    assert!(f.calls("flow.install_status").is_empty());
    assert!(!f.r.template_work_due(now + hour - 1).unwrap());
    assert!(f.r.template_work_due(now + hour).unwrap());
    sweep_templates_at(&f, now + hour).await;
    let request =
        json!({"method":"flow.install_status","params":{"flow_id":"docs-proposals","version":2}});
    assert_eq!(f.calls("flow.install_status"), [request.clone()]);
    assert_eq!(
        f.r.store
            .persona_flow_version_refusal("docs-proposals", 2)
            .unwrap(),
        None
    );

    f.basal.set_install_status("docs-proposals", 2, "declined");
    sweep_templates_at(&f, now + 2 * hour - 1).await;
    assert_eq!(f.calls("flow.install_status").len(), 1);
    sweep_templates_at(&f, now + 2 * hour).await;
    assert_eq!(f.calls("flow.install_status"), [request.clone(), request]);
    assert_eq!(
        f.r.store
            .persona_flow_version_refusal("docs-proposals", 2)
            .unwrap()
            .as_deref(),
        Some("declined")
    );

    let f = f.restart_with_fresh_client();
    let agent = f.agent("gamma", None, true);
    activate_bound_template(&f, &agent, 2);
    sweep_templates_at(&f, now + 3 * hour).await;
    assert_eq!(f.calls("flow.install_status").len(), 2);
    assert_eq!(f.calls("flow.instantiate").len(), 1);
    assert_eq!(f.calls("package.register").len(), 1);
    assert!(f.r.store.persona_flow_bindings(&agent).unwrap().is_empty());

    activate_bound_template(&f, &agent, 3);
    sweep_templates_at(&f, now + 3 * hour + 1).await;
    assert_eq!(
        f.r.store.persona_flow_bindings(&agent).unwrap()[0].version,
        3
    );
}

#[tokio::test]
async fn pending_template_status_recovers_a_missed_approval_event() {
    let f = Fixture::new();
    let package = "approval-test";
    let now = now_ms();
    let hour = 3_600_000;
    let agent = f.agent("missed-approval", None, true);
    // A project template tests approval recovery without scheduling a built-in supersede probe.
    let root = f.scratch.join(".cortexkit/flows").join(package).join("2");
    std::fs::create_dir_all(&root).unwrap();
    std::fs::write(root.join("script.js"), "// project template\n").unwrap();
    std::fs::write(
        root.join("manifest.json"),
        json!({"format":1,"id":package,"version":2,"purpose":"Test template approval",
            "params":{"project_id":{"type":"string"}},
            "template":{"max_per_agent":1,"max_lifetime":"90d"},
            "trigger":{"schedule":{"interval":"15m"}},
            "sinks":[{"agent":"$self","digest_max":"wake"}],"status":["$self"]})
        .to_string(),
    )
    .unwrap();
    f.basal.set_package_pending(package, 2, true);
    f.activate_flows(
        &agent,
        vec![
            json!({"package":package,"version":2,"winning_tier":"project",
        "instance":{"params":{"project_id":"$project_id"}}}),
        ],
    );
    sweep_templates_at(&f, now).await;
    f.basal.set_package_pending(package, 2, false);

    assert!(!f.r.template_work_due(now + hour - 1).unwrap());
    assert!(f.r.template_work_due(now + hour).unwrap());
    sweep_templates_at(&f, now + hour).await;
    f.idle().await;
    assert_eq!(
        f.calls("flow.install_status"),
        [json!({"method":"flow.install_status",
        "params":{"flow_id":package,"version":2}})]
    );
    assert_eq!(f.calls("flow.instantiate").len(), 2);
    let bindings = f.r.store.persona_flow_bindings(&agent).unwrap();
    assert_eq!(bindings.len(), 1);
    assert_eq!(
        (bindings[0].package.as_str(), bindings[0].version),
        (package, 2)
    );
    assert!(f.calls("package.supersede").is_empty());
    assert!(!f.r.template_work_due(now + 2 * hour).unwrap());
}

#[tokio::test]
async fn docs_proposals_moves_the_existing_instance_only_after_approval() {
    let role = "swe-head";
    let f = Fixture::new();
    let agent = f.agent("alpha", None, true);
    f.r.store
        .set_agent_persona_ref(&agent, Some(role), now_ms())
        .unwrap();
    activate_bound_template(&f, &agent, 1);
    sweep_templates_at(&f, now_ms()).await;
    f.basal.sends.lock().unwrap().clear();
    f.approve_package("docs-proposals", 1);
    docs_proposals_active(&f, 1);
    f.idle().await;
    let flow_id = f.r.store.persona_flow_bindings(&agent).unwrap()[0]
        .flow_id
        .clone();

    f.basal.set_package_pending("docs-proposals", 3, true);
    activate_bound_template(&f, &agent, 3);
    f.reconcile(&agent).await;
    assert_eq!(f.calls("flow.instantiate").len(), 2);
    assert_eq!(f.calls("flow.instantiate")[1]["params"]["version"], 3);
    assert_eq!(
        f.r.store.persona_flow_bindings(&agent).unwrap()[0].version,
        1
    );

    f.approve_package("docs-proposals", 3);
    docs_proposals_active(&f, 3);
    f.idle().await;

    let calls = f.calls("flow.instantiate");
    assert_eq!(calls.len(), 3);
    assert_eq!(calls[2], calls[1]);
    assert_eq!(
        calls[2]["params"]["agent_id"],
        calls[0]["params"]["agent_id"]
    );
    assert_eq!(calls[2]["params"]["params"], calls[0]["params"]["params"]);
    assert!(f.calls("flow.instance.end").is_empty());
    let rows = f.r.store.persona_flow_bindings(&agent).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].flow_id, flow_id);
    assert_eq!(rows[0].version, 3);
    assert!(rows[0].owned);
}

#[tokio::test]
async fn bound_template_recovers_renews_and_rebinds_by_project_then_ends_on_drop() {
    let f = Fixture::new();
    let agent = f.agent("alpha", None, true);
    activate_bound_template(&f, &agent, 2);
    let now = now_ms();
    sweep_templates_at(&f, now).await;
    assert_eq!(f.calls("flow.instantiate").len(), 1);
    assert!(
        f.r.store.persona_flow_bindings(&agent).unwrap().is_empty(),
        "Basal's pending-approval reply must not create a binding"
    );
    f.basal.sends.lock().unwrap().clear();
    f.approve_package("docs-proposals", 2);
    let f = f.restart_with_fresh_client();
    sweep_templates_at(&f, now).await;
    let creates = f.calls("flow.instantiate");
    assert_eq!(creates.len(), 1);
    assert_eq!(
        creates[0]["params"],
        json!({"template":"docs-proposals","version":2,
        "agent_id":agent,"params":{"project_id":"pj-alpha"},"expires_in":"365d"})
    );
    assert!(f.calls("flow.instance.ensure").is_empty());
    let row =
        f.r.store
            .persona_flow_bindings(&agent)
            .unwrap()
            .pop()
            .unwrap();
    assert!(row.owned);
    let renewal = now + 335 * 86_400_000;
    sweep_templates_at(&f, renewal - 1).await;
    assert_eq!(f.calls("flow.instantiate").len(), 1);
    sweep_templates_at(&f, renewal).await;
    assert_eq!(
        f.calls("flow.instantiate"),
        vec![creates[0].clone(), creates[0].clone()]
    );
    let renewed =
        f.r.store
            .persona_flow_bindings(&agent)
            .unwrap()
            .pop()
            .unwrap();
    assert_eq!(renewed.flow_id, row.flow_id);
    assert_eq!(renewed.expires_at_ms, renewal + 365 * 86_400_000);
    assert!(renewed.owned, "a live instance keeps ownership on renewal");

    set_agent_project(&f, &agent, Some("pj-other"));
    sweep_templates_at(&f, renewal + 1).await;
    let calls: Vec<_> = f
        .basal
        .sends
        .lock()
        .unwrap()
        .iter()
        .filter(|call| {
            matches!(
                call["method"].as_str(),
                Some("flow.instance.end" | "flow.instantiate")
            )
        })
        .cloned()
        .collect();
    assert_eq!(calls.len(), 4);
    assert_eq!(
        calls[2],
        json!({"method":"flow.instance.end","params":{"flow_id":row.flow_id}})
    );
    assert_eq!(
        calls[3]["params"]["params"],
        json!({"project_id":"pj-other"})
    );
    let new =
        f.r.store
            .persona_flow_bindings(&agent)
            .unwrap()
            .pop()
            .unwrap();
    assert_ne!(new.flow_id, row.flow_id);
    f.activate(&agent, None);
    sweep_templates_at(&f, renewal + 2).await;
    assert_eq!(f.calls("flow.instance.end").len(), 2);
    assert_eq!(
        f.calls("flow.instance.end")[1]["params"]["flow_id"],
        new.flow_id
    );
    assert!(f.r.store.persona_flow_bindings(&agent).unwrap().is_empty());
}

#[tokio::test]
async fn bound_template_skips_projectless_heads_then_ends_on_retirement() {
    let f = Fixture::new();
    let agent = f.agent("alpha", None, true);
    f.r.store
        .set_agent_persona_ref(&agent, Some("swe-head"), now_ms())
        .unwrap();
    activate_bound_template(&f, &agent, 2);
    set_agent_project(&f, &agent, None);
    let now = now_ms();
    sweep_templates_at(&f, now).await;
    f.approve_package("docs-proposals", 2);
    sweep_templates_at(&f, now + 1).await;
    assert!(f.calls("flow.instantiate").is_empty());
    set_agent_project(&f, &agent, Some("pj-restored"));
    sweep_templates_at(&f, now + 2).await;
    assert_eq!(f.calls("flow.instantiate").len(), 1);
    let row =
        f.r.store
            .persona_flow_bindings(&agent)
            .unwrap()
            .pop()
            .unwrap();
    f.r.store.dispose_agent(&agent, now + 3).unwrap();
    sweep_templates_at(&f, now + 3).await;
    assert_eq!(
        f.calls("flow.instance.end")[0]["params"]["flow_id"],
        row.flow_id
    );
    assert!(f.r.store.persona_flow_bindings(&agent).unwrap().is_empty());
}

#[tokio::test]
async fn bound_template_renews_but_never_ends_shared_instances() {
    let f = Fixture::new();
    let alpha = f.agent("alpha", None, true);
    let beta = f.agent("beta", None, true);
    activate_bound_template(&f, &alpha, 2);
    activate_bound_template(&f, &beta, 2);
    let now = now_ms();
    f.basal
        .template_now
        .store(now, std::sync::atomic::Ordering::SeqCst);
    f.approve_package("docs-proposals", 2);
    // Simulate a head having already instantiated exactly the same parameters.
    let owner = f
        .basal
        .apply(
            json!({"method":"flow.instantiate","params":{"template":"docs-proposals","version":2,
        "agent_id":alpha,"params":{"project_id":"pj-alpha"},"expires_in":"30d"}}),
        )
        .unwrap();
    assert_eq!(owner["new"], true);
    f.r.reconcile_agent(&alpha, PackageCardTrigger::Reconcile, now + 1, false)
        .await
        .unwrap();
    let shared =
        f.r.store
            .persona_flow_bindings(&alpha)
            .unwrap()
            .pop()
            .unwrap();
    assert_eq!(shared.flow_id, owner["flow_id"]);
    assert_eq!(shared.expires_at_ms, now + 365 * 86_400_000);
    assert!(!shared.owned);

    // A lost reply to the creation request also cannot prove ownership.
    let instantiated = f.calls("flow.instantiate").len();
    let before = f.basal.template_instance_ids();
    f.basal.control(Control::DropReply);
    let failure =
        f.r.reconcile_agent(&beta, PackageCardTrigger::Reconcile, now + 1, false)
            .await
            .unwrap_err();
    assert_eq!(failure.code, "flow_reconcile_unavailable");
    assert!(failure.message.contains("OutcomeUnknown"));
    assert_eq!(f.calls("flow.instantiate").len(), instantiated + 1);
    assert!(f.r.store.persona_flow_bindings(&beta).unwrap().is_empty());
    let after_lost_reply = f.basal.template_instance_ids();
    let created: Vec<_> = after_lost_reply.difference(&before).collect();
    assert_eq!(created.len(), 1);

    f.r.reconcile_agent(&beta, PackageCardTrigger::Reconcile, now + 2, false)
        .await
        .unwrap();
    let bindings = f.r.store.persona_flow_bindings(&beta).unwrap();
    assert_eq!(bindings.len(), 1);
    assert_eq!(&bindings[0].flow_id, created[0]);
    assert!(!bindings[0].owned);
    assert_eq!(f.basal.template_instance_ids(), after_lost_reply);
    assert_eq!(f.calls("flow.instantiate").len(), instantiated + 2);

    f.activate(&alpha, None);
    f.activate(&beta, None);
    sweep_templates_at(&f, now + 3).await;
    assert!(f.calls("flow.instance.end").is_empty());
    assert!(f.r.store.persona_flow_bindings(&alpha).unwrap().is_empty());
    assert!(f.r.store.persona_flow_bindings(&beta).unwrap().is_empty());
}

#[tokio::test]
async fn bound_template_retries_only_transient_refusals_on_subsequent_passes() {
    let mut f = Fixture::new();
    let now = now_ms();
    for (i, (code, permanent)) in [
        ("agent_moving", false),
        ("agent_registry_unavailable", false),
        ("agent_unknown", true),
        ("param_missing", true),
        ("param_type", true),
        ("lifetime_too_long", true),
        ("instance_limit_reached", true),
    ]
    .into_iter()
    .enumerate()
    {
        let agent = f.agent(&format!("agent-{i}"), None, true);
        activate_bound_template(&f, &agent, 2);
        if i == 0 {
            f.approve_package("docs-proposals", 2);
            f.basal.sends.lock().unwrap().clear();
        }
        f.basal.control(Control::Refuse(code));
        f.r.reconcile_agent(&agent, PackageCardTrigger::Reconcile, now, false)
            .await
            .unwrap();
        assert!(f.r.store.persona_flow_bindings(&agent).unwrap().is_empty());
        assert_eq!(
            f.r.store
                .persona_flow_binding_refusal(&agent, "docs-proposals", 2)
                .unwrap()
                .as_deref(),
            permanent.then_some(code)
        );
        f = f.restart();
        sweep_templates_at(&f, now + 1).await;
        let calls = f.calls("flow.instantiate");
        assert_eq!(
            calls
                .iter()
                .filter(|r| r["params"]["agent_id"] == agent)
                .count(),
            if permanent { 1 } else { 2 },
            "{code}"
        );
    }
}

#[tokio::test]
async fn flow_reconcile_catalog_absence_preserves_rows_and_stops_dials() {
    let mut f = Fixture::new();
    let agent = f.agent("alpha", Some(1), true);
    let before = f.r.store.flow_instances(Some(&agent)).unwrap();
    let state = Arc::new(crate::flow_presence::TestState {
        modules: Mutex::new(Ok(vec![])),
        changes: tokio::sync::watch::channel(0).0,
    });
    Arc::get_mut(&mut f.r).unwrap().presence =
        Some(crate::flow_presence::FlowPresence::for_test(state.clone()));
    f.reconcile(&agent).await;
    assert!(f.basal.sends.lock().unwrap().is_empty());
    assert_eq!(f.r.store.flow_instances(Some(&agent)).unwrap(), before);
    *state.modules.lock().unwrap() = Ok(vec![
        json!({"module_id":"another-provider", "roles":[{"role":"management_surface", "operations":[{"name":"flow.instance.live"}]}]}),
    ]);
    state.changes.send_modify(|n| *n += 1);
    f.reconcile(&agent).await;
    assert!(!f.basal.sends.lock().unwrap().is_empty());
}

#[tokio::test]
async fn unchanged_ledger_skips_recovery_scan_while_change_runs_it() {
    let f = Fixture::new();
    let a = f.agent("alpha", Some(1), true);
    f.installed(&a).await;

    // First recover runs because watermark was None on clean reconciler.
    f.recover().await;
    assert_eq!(
        f.r.recovery_scans_run
            .load(std::sync::atomic::Ordering::SeqCst),
        1
    );
    assert_eq!(
        f.r.recovery_scans_skipped
            .load(std::sync::atomic::Ordering::SeqCst),
        0
    );
    let sends1 = f.basal.sends.lock().unwrap().len();

    // Second recover with unchanged ledger skips full scan.
    f.recover().await;
    assert_eq!(
        f.r.recovery_scans_run
            .load(std::sync::atomic::Ordering::SeqCst),
        1
    );
    assert_eq!(
        f.r.recovery_scans_skipped
            .load(std::sync::atomic::Ordering::SeqCst),
        1
    );
    assert_eq!(f.basal.sends.lock().unwrap().len(), sends1);

    // A ledger change (e.g. activating a new version on agent a) updates watermark and triggers recovery.
    f.activate(&a, Some(2));
    f.declare_unapproved(&a).await;
    f.approve(2);

    f.recover().await;
    assert_eq!(
        f.r.recovery_scans_run
            .load(std::sync::atomic::Ordering::SeqCst),
        2
    );
    // Allow background convergence from recover to settle
    f.recover().await;
    let sends2 = f.basal.sends.lock().unwrap().len();
    assert!(sends2 > sends1);

    // Now with settled ledger, subsequent recover skips!
    f.recover().await;
    assert_eq!(
        f.r.recovery_scans_skipped
            .load(std::sync::atomic::Ordering::SeqCst),
        2
    );
    assert_eq!(f.basal.sends.lock().unwrap().len(), sends2);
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

/// Record what Entorhinal says about where `agent` is held. A later call
/// needs a higher epoch to replace the earlier observation.
fn set_residence(f: &Fixture, agent: &str, status: &str, epoch: i64) {
    use prefrontal_core_store::entorhinal_residence::EntorhinalResidence;
    let recorded =
        f.r.store
            .record_entorhinal_residence(&EntorhinalResidence {
                agent_id: agent.into(),
                status: status.into(),
                holder: (status == "held_elsewhere").then(|| "other-computer".into()),
                holder_box: None,
                holder_name: None,
                epoch,
                observed_at_ms: now_ms(),
            })
            .unwrap();
    assert!(recorded);
}

fn refusal(code: &str, detail: Value) -> Control {
    let mut body = ErrorBody::new(code, "fixture refusal");
    body.detail = Some(detail);
    Control::RefuseBody(body)
}

#[tokio::test]
async fn moved_away_agent_gets_no_ensure_and_converges_when_it_returns() {
    let f = Fixture::new();
    let a = f.agent("alpha", Some(1), true);
    f.declare_unapproved(&a).await;
    let watermark = f.r.store.flow_recovery_high_water_mark().unwrap();
    set_residence(&f, &a, "held_elsewhere", 1);
    assert!(!f.r.store.agent_held_here(&a).unwrap());
    // Recovery must notice when an agent leaves or comes back.
    assert_ne!(
        f.r.store.flow_recovery_high_water_mark().unwrap(),
        watermark
    );
    f.approve(1);
    f.reconcile(&a).await;
    approval_changed(&f.r, "dark-wake", 1).unwrap();
    f.idle().await;
    f.recover().await;
    assert!(f.calls("flow.instance.ensure").is_empty());
    let row = f.row(&a);
    assert!(row.marker.is_none());
    assert_eq!(row.last_error, None);
    assert_eq!(row.confirmed_version, None);
    // Skipping is not a failure: no backoff and no retry is scheduled.
    assert_eq!(f.r.agent_lock(&a).lock().await.retry_at, 0);
    assert!(f.r.retries_due(i64::MAX).is_empty());

    set_residence(&f, &a, "held_here", 2);
    f.recover().await;
    assert_eq!(f.calls("flow.instance.ensure").len(), 1);
    assert_eq!(f.row(&a).confirmed_version, Some(1));
}

#[tokio::test]
async fn archived_agent_gets_no_remove_and_converges_when_it_returns() {
    let f = Fixture::new();
    let a = f.agent("alpha", Some(1), true);
    f.installed(&a).await;
    set_residence(&f, &a, "archived", 1);
    assert!(!f.r.store.agent_held_here(&a).unwrap());
    let id = f.row(&a).flow_id;
    f.r.store
        .set_flow_instance_override(&id, InstanceOverride::Disabled, now_ms())
        .unwrap();
    override_changed(&f.r, &a).unwrap();
    f.idle().await;
    f.recover().await;
    assert!(f.calls("flow.instance.remove").is_empty());
    let row = f.row(&a);
    assert!(row.marker.is_none());
    assert_eq!(row.confirmed_version, Some(1));
    assert_eq!(f.basal.instance("dark-wake", &a), Some((1, false)));

    set_residence(&f, &a, "held_here", 2);
    f.recover().await;
    assert_eq!(f.calls("flow.instance.remove").len(), 1);
    assert_eq!(f.basal.instance("dark-wake", &a), Some((1, true)));
}

#[tokio::test]
async fn agent_archived_reply_keeps_the_marker_without_error_and_resends_on_return() {
    let f = Fixture::new();
    let a = f.agent("alpha", Some(1), true);
    f.declare_unapproved(&a).await;
    f.approve(1);
    let marker =
        f.r.store
            .commit_flow_instance_marker(
                &f.row(&a).flow_id,
                InstanceOp::Ensure { version: 1 },
                now_ms(),
            )
            .unwrap();
    // Basal and this computer agree the agent is archived.
    set_residence(&f, &a, "archived", 1);
    f.basal.control(refusal(
        "agent_archived",
        json!({"agent_id": a, "archive_id": "archive-1"}),
    ));
    f.r.launch(marker.clone(), false, None);
    f.idle().await;
    assert_eq!(f.calls("flow.instance.ensure").len(), 1);
    let row = f.row(&a);
    assert_eq!(row.marker.as_ref(), Some(&marker));
    assert_eq!(row.last_error, None);
    assert_eq!(f.r.agent_lock(&a).lock().await.retry_at, 0);
    assert!(f.r.retries_due(i64::MAX).is_empty());
    f.recover().await;
    assert_eq!(f.calls("flow.instance.ensure").len(), 1);

    set_residence(&f, &a, "held_here", 2);
    f.recover().await;
    let calls = f.calls("flow.instance.ensure");
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[1]["params"]["generation"], marker.generation);
    let row = f.row(&a);
    assert_eq!(row.confirmed_version, Some(1));
    assert_eq!(row.generation, marker.generation);
}

#[tokio::test]
async fn basal_archive_sample_agent_archived_keeps_marker_without_error_and_resends_on_return() {
    // Pinned copy of Basal's real `agent_archived` op-wire refusal, recorded
    // while the archived agent's own route reinstalls its flow (see
    // `test-vectors/basal-agent-data-archive-v1/README.md`). The error body
    // is decoded the way production decodes a daemon ERROR body instead of
    // being built by hand, so drift in the recorded wire shape fails here.
    const SAMPLE: &str = include_str!(
        "../../../../test-vectors/basal-agent-data-archive-v1/reinstall-while-archived.json"
    );
    let exchanges: Value = serde_json::from_str(SAMPLE).unwrap();
    let exchange = exchanges
        .as_array()
        .and_then(|cases| {
            cases
                .iter()
                .find(|case| case["name"] == "reinstall-while-archived")
        })
        .expect("sample holds the reinstall-while-archived exchange");
    assert_eq!(exchange["request"]["method"], "flow.install");
    let body: ErrorBody = serde_json::from_value(exchange["error"].clone())
        .expect("recorded refusal decodes as a daemon ERROR body");
    assert_eq!(body.code, "agent_archived");
    let archive_id = body
        .detail
        .as_ref()
        .and_then(|detail| detail["archive_id"].as_str())
        .unwrap_or_default();
    assert_eq!(archive_id.len(), 32);
    assert!(
        archive_id
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase()),
        "archive_id is 32 lowercase hex"
    );
    assert!(AGENT_AWAY_REFUSALS.contains(&body.code.as_str()));

    let f = Fixture::new();
    let a = f.agent("alpha", Some(1), true);
    f.declare_unapproved(&a).await;
    f.approve(1);
    let marker =
        f.r.store
            .commit_flow_instance_marker(
                &f.row(&a).flow_id,
                InstanceOp::Ensure { version: 1 },
                now_ms(),
            )
            .unwrap();
    // Basal and this computer agree the agent is archived.
    set_residence(&f, &a, "archived", 1);
    f.basal.control(Control::RefuseBody(body));
    f.r.launch(marker.clone(), false, None);
    f.idle().await;
    assert_eq!(f.calls("flow.instance.ensure").len(), 1);
    let row = f.row(&a);
    assert_eq!(row.marker.as_ref(), Some(&marker));
    assert_eq!(row.last_error, None);
    assert_eq!(f.r.agent_lock(&a).lock().await.retry_at, 0);
    assert!(f.r.retries_due(i64::MAX).is_empty());
    f.recover().await;
    assert_eq!(f.calls("flow.instance.ensure").len(), 1);

    set_residence(&f, &a, "held_here", 2);
    f.recover().await;
    let calls = f.calls("flow.instance.ensure");
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[1]["params"]["generation"], marker.generation);
    let row = f.row(&a);
    assert_eq!(row.confirmed_version, Some(1));
    assert_eq!(row.generation, marker.generation);
}

#[tokio::test]
async fn agent_moved_reply_while_held_here_backs_off_then_resends_once() {
    let f = Fixture::new();
    let a = f.agent("alpha", Some(1), true);
    f.declare_unapproved(&a).await;
    f.approve(1);
    f.basal.control(refusal(
        "agent_moved",
        json!({"agent_id": a, "holder_box": "0123456789abcdef0123456789abcdef"}),
    ));
    f.reconcile(&a).await;
    let attempts = f.calls("flow.instance.ensure");
    assert_eq!(attempts.len(), 1);
    let row = f.row(&a);
    let marker = row.marker.unwrap();
    assert_eq!(row.last_error, None);
    // This computer still thinks it holds the agent, so it backs off.
    let retry_at = f.r.agent_lock(&a).lock().await.retry_at;
    assert!(retry_at > 0);
    f.r.reconcile_agent(&a, PackageCardTrigger::Reconcile, retry_at - 1, true)
        .await
        .unwrap();
    f.idle().await;
    assert_eq!(f.calls("flow.instance.ensure").len(), 1);
    f.r.reconcile_agent(&a, PackageCardTrigger::Reconcile, retry_at, true)
        .await
        .unwrap();
    f.idle().await;
    assert_eq!(
        f.calls("flow.instance.ensure"),
        [attempts[0].clone(), attempts[0].clone()]
    );
    assert_eq!(f.row(&a).confirmed_version, Some(1));
    assert_eq!(f.row(&a).generation, marker.generation);
    assert_eq!(f.r.agent_lock(&a).lock().await.retry_at, 0);
}

#[tokio::test]
async fn other_unknown_refusal_clears_the_marker_and_records_its_code() {
    let f = Fixture::new();
    let a = f.agent("alpha", Some(1), true);
    f.declare_unapproved(&a).await;
    f.approve(1);
    f.basal
        .control(refusal("agent_frozen", json!({"agent_id": a})));
    f.reconcile(&a).await;
    assert_eq!(f.calls("flow.instance.ensure").len(), 1);
    let row = f.row(&a);
    assert!(row.marker.is_none());
    assert_eq!(row.last_error.as_deref(), Some("agent_frozen"));
}

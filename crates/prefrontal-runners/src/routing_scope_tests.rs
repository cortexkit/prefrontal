use super::s09_tests::{bytes, describe_estimates, input, panel, recorder, seat, Peer};
use super::*;
use crate::scope_owner::{
    self, AcceptedApply, PublicationCoordinator, RunScopeChange, RunScopeOwner, SyncedView,
};
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Mutex,
};
use subc_client_rs::{async_trait, ScopeCallError, ScopeSelector};
use subc_protocol::scope::{
    ScopeEndOutcome, ScopeEndResult, ScopeKind, ScopeRecord, ScopeRecordOutcome, ScopeRecordResult,
};
use tokio::sync::watch;

const CORE: &str = "core-project";
const REVIEW: &str = "review-project";

struct ScopeOwner {
    coordinator: Arc<PublicationCoordinator>,
    view: watch::Receiver<SyncedView>,
    generation: AtomicU64,
}

impl crate::upgrade_readiness::ReadinessOwner for ScopeOwner {}

#[async_trait]
impl RunScopeOwner for ScopeOwner {
    fn synced_view(&self) -> watch::Receiver<SyncedView> {
        self.view.clone()
    }

    fn scope_apply_supported(&self) -> bool {
        true
    }

    fn coordinator(&self) -> Arc<PublicationCoordinator> {
        self.coordinator.clone()
    }

    fn next_generation(&self, _: i64) -> u64 {
        self.generation.fetch_add(1, Ordering::SeqCst) + 1
    }

    async fn routing_operation_record(
        &self,
        scope_ref: String,
        folder: &Path,
    ) -> Result<ScopeRecord, String> {
        let mut record = ScopeRecord::new(scope_ref, 1, ScopeKind::Ephemeral);
        record.workdir = Some(folder.to_str().unwrap().into());
        record.project_id =
            crate::persona::workspace_prompt::routing_project(folder).map(|(id, _)| id);
        Ok(record)
    }

    async fn routing_folder_project(
        &self,
        folder: &Path,
    ) -> Result<(PathBuf, Option<String>), String> {
        Ok((
            folder.to_owned(),
            crate::persona::workspace_prompt::routing_project(folder).map(|(id, _)| id),
        ))
    }

    async fn apply_run_scope(
        &self,
        generation: u64,
        change: RunScopeChange,
    ) -> Result<AcceptedApply, ScopeCallError> {
        let (results, end_results) = match change {
            RunScopeChange::Open(record) => (
                vec![ScopeRecordResult {
                    scope_ref: record.scope_ref,
                    scope_epoch: record.scope_epoch,
                    outcome: ScopeRecordOutcome::Created,
                    code: None,
                    message: None,
                    version: Some(1),
                    parent_state: None,
                }],
                vec![],
            ),
            RunScopeChange::End(end) => (
                vec![],
                vec![ScopeEndResult::new(
                    end.scope_ref,
                    end.scope_epoch,
                    ScopeEndOutcome::Ended,
                )],
            ),
        };
        Ok(AcceptedApply {
            generation,
            results,
            end_results,
            ended: vec![],
        })
    }
}

struct ScopedLink {
    peer: Arc<Peer>,
    coordinator: Arc<PublicationCoordinator>,
    calls: Mutex<Vec<(Value, ScopeRecord)>>,
}

impl RoutingLink for ScopedLink {
    fn call(&self, _: Vec<u8>) -> BoxFuture<'_, Result<Vec<u8>, RoutingCallError>> {
        panic!("routing call has no scope")
    }

    fn call_scoped_with_timeout(
        &self,
        body: Vec<u8>,
        scope: ScopeSelector,
        _: Duration,
    ) -> BoxFuture<'_, Result<Vec<u8>, RoutingCallError>> {
        let record = self.coordinator.routing_operations.lock().unwrap()[&scope.scope_ref].clone();
        self.calls
            .lock()
            .unwrap()
            .push((serde_json::from_slice(&body).unwrap(), record));
        self.peer.call(body)
    }

    fn catalog_list(&self) -> BoxFuture<'_, Result<RouteModuleCatalog, RoutingCallError>> {
        self.peer.catalog_list()
    }
}

struct ScopedDialer(Arc<ScopedLink>);

impl RoutingDialer for ScopedDialer {
    fn requires_scope(&self) -> bool {
        true
    }

    fn dial(&self) -> BoxFuture<'_, Result<Arc<dyn RoutingLink>, String>> {
        let link: Arc<dyn RoutingLink> = self.0.clone();
        Box::pin(async { Ok(link) })
    }
}

struct Fixture {
    recorder: LazyRoutingCooldownRecorder,
    link: Arc<ScopedLink>,
    owner: Arc<dyn RunScopeOwner>,
    review_root: PathBuf,
    _scratch: prefrontal_core_store::ScratchDir,
}

impl Fixture {
    fn new(replies: Vec<Result<Vec<u8>, RoutingCallError>>) -> Self {
        use crate::persona::workspace_prompt::observe_project_directory;
        let scratch = prefrontal_core_store::ScratchDir::new("routing-operation-projects");
        let core_root = scratch.path().join("core");
        let review_root = scratch.path().join("review");
        for (project, root) in [(CORE, &core_root), (REVIEW, &review_root)] {
            std::fs::create_dir(root).unwrap();
            observe_project_directory(project, root);
        }
        let (_, peer) = recorder(replies, vec![]);
        let coordinator = Arc::new(PublicationCoordinator::default());
        let link = Arc::new(ScopedLink {
            peer,
            coordinator: coordinator.clone(),
            calls: Mutex::default(),
        });
        let mut recorder =
            LazyRoutingCooldownRecorder::with_dialer(Arc::new(ScopedDialer(link.clone())));
        recorder.project_root = Some(core_root);
        let owner: Arc<dyn RunScopeOwner> = Arc::new(ScopeOwner {
            coordinator,
            view: watch::channel(SyncedView {
                passes: 1,
                ..Default::default()
            })
            .1,
            generation: AtomicU64::default(),
        });
        scope_owner::set_current_scope_owner(owner.clone());
        Self {
            recorder,
            link,
            owner,
            review_root,
            _scratch: scratch,
        }
    }

    fn calls(&self, method: &str) -> Vec<(Value, ScopeRecord)> {
        self.link
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(body, _)| body["method"] == method)
            .cloned()
            .collect()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        scope_owner::clear_current_scope_owner(&self.owner);
    }
}

#[tokio::test]
async fn pinnable_models_uses_the_workers_project_stamp_and_unmodified_search() {
    let mut describe = describe_estimates();
    describe["result"]["capabilities"]
        .as_array_mut()
        .unwrap()
        .push(json!("pinnable_models"));
    describe["result"]["ops"]
        .as_array_mut()
        .unwrap()
        .push(json!("route.pinnable_models"));
    let fixture = Fixture::new(vec![
        bytes(describe),
        bytes(
            json!({"result":{"catalog_version":"next", "consumer":"prefrontal.mason", "models":[]}}),
        ),
        Err(RoutingCallError::Module {
            code: "invalid_request".into(),
            message: "The cursor was refused.".into(),
            detail: Some(json!({"field":"cursor"})),
        }),
    ]);
    let folder = fixture.review_root.join("subdir");
    std::fs::create_dir(&folder).unwrap();
    let query = "  GéMiNi  ";
    fixture
        .recorder
        .pinnable_models(&folder, Some(query), Some("opaque=2"))
        .await
        .unwrap();
    let error = fixture
        .recorder
        .pinnable_models(&folder, None, Some("expired"))
        .await
        .unwrap_err();
    let refusal = v1_select_refusal(&error).unwrap();
    assert_eq!(refusal.code, RefusalCode::InvalidRequest);
    assert_eq!(refusal.detail["field"], "cursor");
    let overlong = "é".repeat(129);
    let error = fixture
        .recorder
        .pinnable_models(&folder, Some(&overlong), None)
        .await
        .unwrap_err();
    assert_eq!(v1_select_refusal(&error).unwrap().detail["field"], "query");

    let calls = fixture.calls("route.pinnable_models");
    assert_eq!(calls.len(), 2);
    assert_eq!(
        calls[0].0["params"],
        json!({"consumer": "prefrontal.mason", "query": query, "cursor": "opaque=2"})
    );
    for (_, scope) in calls {
        assert_eq!(scope.project_id.as_deref(), Some(REVIEW));
        assert_eq!(scope.workdir.as_deref(), folder.to_str());
    }
}

#[tokio::test]
async fn pinnable_models_does_not_send_without_the_advertised_group() {
    let mut describe = describe_estimates();
    describe["result"]["ops"]
        .as_array_mut()
        .unwrap()
        .push(json!("route.pinnable_models"));
    let fixture = Fixture::new(vec![bytes(describe)]);
    let error = fixture
        .recorder
        .pinnable_models(&fixture.review_root, None, None)
        .await
        .unwrap_err();
    let refusal = v1_select_refusal(&error).unwrap();
    assert_eq!(refusal.code, RefusalCode::RoutingUnavailable);
    assert_eq!(refusal.detail["operation"], "route.pinnable_models");
    assert_eq!(
        fixture.link.calls.lock().unwrap().len(),
        1,
        "only role.describe is sent"
    );
}

#[tokio::test]
async fn panel_estimate_choice_and_replacement_scope_names_the_review_project() {
    use cortexkit_role_routing::panel::PanelReplacement;
    use cortexkit_role_routing::select::ProjectSettings;
    let project_seat = |provider| {
        let mut seat = seat(0, provider, "m");
        seat.answer = seat.answer.with_project_settings(ProjectSettings::None);
        seat
    };
    let estimate: Value = serde_json::from_str(include_str!(
        "../../../test-vectors/route-select-panel-estimate-v1/three-seats.json"
    ))
    .unwrap();
    let fixture = Fixture::new(vec![
        bytes(describe_estimates()),
        bytes(estimate["reply"].clone()),
        bytes(panel(vec![project_seat("a")])),
        bytes(json!({"result":PanelReplacement::seated("panel", project_seat("b"))})),
    ]);
    let review_folder = fixture.review_root.join("subdir");
    std::fs::create_dir(&review_folder).unwrap();
    let mut request = input();
    request.project_root = Some(review_folder.to_str().unwrap().into());
    fixture
        .recorder
        .estimate_panel(request.clone())
        .await
        .unwrap();
    let selected = fixture.recorder.select_panel(request).await.unwrap();
    let record = selected.policy.unwrap()[routing_panels::PANEL_RECORD].clone();
    fixture
        .recorder
        .replace_panel(record, 0, vec![], None)
        .await
        .unwrap();

    let calls = fixture.calls(ROUTE_SELECT_PANEL_OP);
    assert_eq!(calls.len(), 3);
    assert_eq!(calls[0].0["params"]["estimate"], true);
    assert!(calls[1].0["params"].get("class").is_some());
    assert!(calls[2].0["params"].get("replace").is_some());
    for ((_, scope), folder) in
        calls
            .iter()
            .zip([&review_folder, &review_folder, &fixture.review_root])
    {
        assert_eq!(scope.project_id.as_deref(), Some(REVIEW));
        assert_eq!(scope.workdir.as_deref(), folder.to_str());
    }
}

#[tokio::test]
async fn decision_project_cache_stays_bounded_and_evicted_reports_keep_their_project() {
    let fixture = Fixture::new(vec![
        bytes(describe_estimates()),
        bytes(json!({"result":{"decision_id":"old","report_id":"report","outcome":"cancelled"}})),
    ]);
    let store = Arc::new(
        prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
            "routing-cache",
            fixture
                ._scratch
                .path()
                .join("routing-cache.db")
                .to_string_lossy(),
        ))
        .unwrap(),
    );
    store
        .routing_report_register_decision("old", Some(REVIEW), 1)
        .unwrap();
    fixture.recorder.set_report_store(store);
    fixture
        .recorder
        .restore_decision_project("old", Some(REVIEW));
    for n in 0..(2 * MAX_DECISION_PROJECTS) {
        fixture
            .recorder
            .restore_decision_project(&format!("dec-{n}"), Some(CORE));
    }
    assert!(fixture.recorder.decision_projects.0.lock().unwrap().len() <= MAX_DECISION_PROJECTS);
    assert!(fixture.recorder.decision_project("old").is_none());
    fixture
        .recorder
        .report(&json!({"decision_id":"old","outcome":"cancelled"}))
        .await
        .unwrap();
    assert_eq!(
        fixture.calls("route.report")[0].1.project_id.as_deref(),
        Some(REVIEW)
    );
}

#[tokio::test]
async fn report_scope_names_its_decision_project_after_restart() {
    let fixture = Fixture::new(vec![
        bytes(describe_estimates()),
        bytes(
            json!({"result":{"decision_id":"decision","report_id":"report","outcome":"cancelled"}}),
        ),
    ]);
    let store = Arc::new(
        prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
            "routing-operation-projects",
            fixture._scratch.path().join("store.db").to_string_lossy(),
        ))
        .unwrap(),
    );
    store
        .routing_report_register_decision("decision", Some(REVIEW), 1)
        .unwrap();
    fixture.recorder.set_report_store(store);
    fixture
        .recorder
        .report(&json!({"decision_id":"decision","outcome":"cancelled"}))
        .await
        .unwrap();

    let calls = fixture.calls("route.report");
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].1.project_id.as_deref(), Some(REVIEW));
    assert_eq!(calls[0].1.workdir.as_deref(), fixture.review_root.to_str());
}

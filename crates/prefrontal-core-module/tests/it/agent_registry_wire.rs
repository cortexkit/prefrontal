use std::collections::BTreeSet;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;

use prefrontal_core_module::agent_registry_ops::{
    self, AuthorityAgreement, AuthorityAgreementState, DisabledWorkspaceAuthority, RegistryCaller,
    RegistryOpError, ReplicaAuthorityAgreement, ResidenceEnvironment, WorkspaceAuthority,
    WorkspaceAuthorityOutcome,
};
use prefrontal_core_module::projects_consumer::{
    EnumeratedProject, ProjectsConsumer, ProjectsEnumerateResult, ProjectsResolveResult,
    UnavailableCause,
};
use prefrontal_core_module::residence::{QuarantineRecord, ResidenceDriver, ResidenceError};
use prefrontal_core_store::agent_registry::{
    AgentResidence, AgentRole, AgentRow, ResidenceHarness, ResidenceState,
};
use prefrontal_core_store::{dev_descriptor, AlfonsoCoreStore};
use rusqlite::{params, Connection};
use serde_json::{json, Value};
use subc_protocol::manifest::ManagementOperationKind;

static NEXT_DATABASE: AtomicU64 = AtomicU64::new(0);

fn fresh_store(label: &str) -> (AlfonsoCoreStore, std::path::PathBuf) {
    let serial = NEXT_DATABASE.fetch_add(1, Ordering::Relaxed);
    // nanos: cross-run uniqueness under pid reuse
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .subsec_nanos();
    let path = prefrontal_test_support::scratch_root().join(format!(
        "prefrontal-agent-wire-{label}-{}-{nanos}-{serial}.sqlite",
        std::process::id()
    ));
    let store = prefrontal_core_store::open_migrated_for_tests(&dev_descriptor(
        &format!("agent-wire-{label}-{}-{serial}", std::process::id()),
        path.to_string_lossy().to_string(),
    ))
    .unwrap();
    Connection::open(&path)
        .unwrap()
        .execute(
            "INSERT INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES ('machine-local','local','local')",
            [],
        )
        .unwrap();
    (store, path)
}

/// Test stores open with the identity replica active; put this one back to
/// the state of a store still waiting for its first identity import.
fn await_first_import(path: &std::path::Path) {
    Connection::open(path)
        .unwrap()
        .execute(
            "UPDATE agent_identity_cutover SET state='awaiting_import'",
            [],
        )
        .unwrap();
}

fn residence_json() -> Value {
    json!({
        "machine_id": "machine-local",
        "harness": "opencode",
        "address_json": { "version": 1, "server": "server-1", "session": "session-1" },
    })
}

fn create_params(name: &str) -> Value {
    json!({
        "role": "assistant",
        "name": name,
        "tag": "Coordinates work",
        "persona_ref": "persona/default",
        "residence": residence_json(),
    })
}

fn dispatch_as_operator(
    method: &str,
    params: Value,
    store: &AlfonsoCoreStore,
) -> Result<Value, RegistryOpError> {
    struct NoResidenceContact;
    impl ResidenceEnvironment for NoResidenceContact {
        fn validate_contact(&self, _: &AgentResidence) -> Result<(), ResidenceError> {
            panic!("this test does not contact a residence")
        }

        fn driver(&self, _: ResidenceHarness) -> Arc<dyn ResidenceDriver> {
            panic!("this test does not use a residence driver")
        }

        fn publish_quarantine(
            &self,
            _: &str,
            _: &str,
            _: i64,
            _: &[u8],
        ) -> Result<QuarantineRecord, ResidenceError> {
            panic!("this test does not write quarantine data")
        }
    }
    agent_registry_ops::dispatch_with_residence(
        method,
        params,
        store,
        &DisabledWorkspaceAuthority,
        &ReplicaAuthorityAgreement,
        &NoResidenceContact,
        &RegistryCaller::Operator,
    )
}

fn created_agent_id(reply: &Value) -> String {
    reply
        .pointer("/agent/agent_id")
        .and_then(Value::as_str)
        .unwrap()
        .to_owned()
}

#[derive(Clone, Copy)]
struct FixedAgreement(AuthorityAgreementState);

impl AuthorityAgreement for FixedAgreement {
    fn evaluate(&self) -> AuthorityAgreementState {
        self.0
    }
}

struct FixedWorkspaceAuthority {
    outcome: WorkspaceAuthorityOutcome,
    calls: AtomicUsize,
}

impl FixedWorkspaceAuthority {
    fn new(outcome: WorkspaceAuthorityOutcome) -> Self {
        Self {
            outcome,
            calls: AtomicUsize::new(0),
        }
    }
}

impl WorkspaceAuthority for FixedWorkspaceAuthority {
    fn resolve_project(&self, _project_id: &str) -> WorkspaceAuthorityOutcome {
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.outcome.clone()
    }
}

#[derive(Clone)]
struct FixedProjects(Result<ProjectsEnumerateResult, UnavailableCause>);

impl ProjectsConsumer for FixedProjects {
    fn enumerate<'a>(
        &'a self,
    ) -> Pin<Box<dyn Future<Output = Result<ProjectsEnumerateResult, UnavailableCause>> + Send + 'a>>
    {
        let result = self.0.clone();
        Box::pin(async move { result })
    }

    fn resolve<'a>(
        &'a self,
        _canonical_root: &'a str,
    ) -> Pin<Box<dyn Future<Output = Option<ProjectsResolveResult>> + Send + 'a>> {
        Box::pin(async { None })
    }

    fn is_connected(&self) -> bool {
        true
    }
}

fn enumerated_project(project_id: &str, workspace_id: Option<&str>) -> EnumeratedProject {
    EnumeratedProject {
        rootless: false,
        project_id: project_id.to_owned(),
        name: project_id.to_owned(),
        workspace_id: workspace_id.map(str::to_owned),
        roots: vec![format!("/{project_id}")],
        root_records: None,
        implicit: false,
        ref_kind: "registered".to_owned(),
        device_fingerprint: None,
        last_route_activity_ms: None,
    }
}

fn fixed_projects(store: &AlfonsoCoreStore, projects: Vec<EnumeratedProject>) -> FixedProjects {
    // Populate the same durable placement seam as the background consumer.
    // The request consumer refuses: a successful roster cannot proxy it.
    store
        .replace_agent_placement(
            &prefrontal_core_store::agent_identity_replica::PlacementSnapshot {
                watermark: "1".into(),
                last_success_ms: 1,
                lag_ms: 0,
                projects: projects
                    .into_iter()
                    .map(
                        |p| prefrontal_core_store::agent_identity_replica::Placement {
                            rootless: p.rootless,
                            project_id: p.project_id,
                            workspace_id: p.workspace_id,
                            roots: p.roots,
                        },
                    )
                    .collect(),
            },
        )
        .unwrap();
    FixedProjects(Err(UnavailableCause::TargetUnavailable))
}

#[test]
fn manifest_pins_exactly_seven_registry_queries_and_fifteen_mutations() {
    let operations = agent_registry_ops::operations();
    assert_eq!(operations.len(), 22);
    let query_names = operations
        .iter()
        .filter(|operation| operation.kind == ManagementOperationKind::Query)
        .map(|operation| operation.name.as_str())
        .collect::<BTreeSet<_>>();
    assert_eq!(
        query_names,
        BTreeSet::from([
            "agent.avatar_read",
            "agent.flip_status",
            "agent.github_identity",
            "agent.list",
            "agent.peer_roster",
            "agent.resolve",
            "agent.resolve_name",
        ])
    );
    assert_eq!(
        operations
            .iter()
            .filter(|operation| operation.kind == ManagementOperationKind::Mutate)
            .count(),
        15
    );
    for op in ["agent.import", "agent.adopt_cutover"] {
        assert!(operations
            .iter()
            .any(|entry| entry.name == op && entry.kind == ManagementOperationKind::Mutate));
    }
    let (store, _) = fresh_store("retired-registry-operations");
    for op in ["agent.fleet_overview", "agent.set_sleep"] {
        assert!(!agent_registry_ops::handles(op));
        assert_eq!(
            agent_registry_ops::dispatch(op, json!({}), &store)
                .unwrap_err()
                .code,
            "unknown_method"
        );
    }
    assert!(operations
        .iter()
        .all(|operation| agent_registry_ops::handles(&operation.name)));
}

#[test]
fn closed_decoding_precedes_every_residence_contact_gate() {
    let (store, _) = fresh_store("decode-first");
    let malformed = agent_registry_ops::dispatch(
        "agent.deliver",
        json!({
            "agent_id": "missing",
            "delivery_id": "delivery-1",
            "body": {},
            "urgency": "normal",
            "unknown": true,
        }),
        &store,
    )
    .unwrap_err();
    assert_eq!(malformed.code, "invalid_request");

    let malformed_address = dispatch_as_operator(
        "agent.flip_residence",
        json!({
            "agent_id": "missing",
            "expected_residence_epoch": 0,
            "destination": {
                "machine_id": "machine-local",
                "harness": "opencode",
                "address_json": { "version": 1, "server": "server-1", "session": "session-1", "extra": true },
            },
            "mode": "graceful",
            "flip_id": "flip-1",
        }),
        &store,
    )
    .unwrap_err();
    assert_eq!(malformed_address.code, "invalid_residence");
}

#[test]
fn contact_ops_refuse_before_target_reads_but_flip_status_is_passive() {
    let (store, path) = fresh_store("contact-class");
    await_first_import(&path);
    let cases = [
        (
            "agent.deliver",
            json!({
                "agent_id": "missing",
                "delivery_id": "delivery-1",
                "body": {},
                "urgency": "high",
            }),
        ),
        ("agent.wake", json!({ "agent_id": "missing" })),
        ("agent.materialize", json!({ "agent_id": "missing" })),
        (
            "agent.flip_residence",
            json!({
                "agent_id": "missing",
                "expected_residence_epoch": 0,
                "destination": residence_json(),
                "mode": "forced",
                "flip_id": "flip-1",
            }),
        ),
    ];
    for (method, params) in cases {
        let error = if method == agent_registry_ops::OP_FLIP_RESIDENCE {
            dispatch_as_operator(method, params, &store)
        } else {
            agent_registry_ops::dispatch(method, params, &store)
        }
        .unwrap_err();
        assert_eq!(error.code, "registry_not_activated", "{method}");
    }

    let status = agent_registry_ops::dispatch(
        "agent.flip_status",
        json!({ "agent_id": "missing", "flip_id": "flip-1" }),
        &store,
    )
    .unwrap_err();
    assert_eq!(status.code, "unknown_agent");
}

#[test]
fn marker_store_fault_is_immediate_and_not_a_transport_failure() {
    let (store, path) = fresh_store("storage-fault");
    Connection::open(path)
        .unwrap()
        .execute("DROP TABLE agent_identity_cutover", [])
        .unwrap();
    let error = agent_registry_ops::dispatch_with_authorities(
        "agent.wake",
        json!({ "agent_id": "missing" }),
        &store,
        &FixedWorkspaceAuthority::new(WorkspaceAuthorityOutcome::Disabled),
        &FixedAgreement(AuthorityAgreementState::RegistryActive),
    )
    .unwrap_err();
    assert_eq!(error.code, "transient_storage_failure");
}

#[tokio::test]
async fn direct_queries_and_mutations_round_trip_closed_reply_shapes() {
    let (store, _) = fresh_store("direct-round-trip");
    let first = created_agent_id(
        &agent_registry_ops::dispatch("agent.create", create_params("Alpha"), &store).unwrap(),
    );
    let second = created_agent_id(
        &agent_registry_ops::dispatch("agent.create", create_params("Beta"), &store).unwrap(),
    );

    assert!(!agent_registry_ops::handles("agent.update_wake_policy"));

    let page = agent_registry_ops::dispatch(
        "agent.list",
        json!({ "role": "assistant", "limit": 1 }),
        &store,
    )
    .unwrap();
    assert_eq!(page["agents"].as_array().unwrap().len(), 1);
    assert!(page["agents"][0].get("sleep").is_none());
    assert!(page["agents"][0].get("wake_policy_version").is_none());
    assert!(page["next_cursor"].is_string());
    let remainder = agent_registry_ops::dispatch(
        "agent.list",
        json!({ "cursor": page["next_cursor"], "limit": 10 }),
        &store,
    )
    .unwrap();
    assert_eq!(remainder["agents"].as_array().unwrap().len(), 1);
    assert!(remainder.get("next_cursor").is_none());

    let unknown_self = agent_registry_ops::dispatch(
        "agent.merge",
        json!({ "agent_id": "missing", "into_agent_id": "missing" }),
        &store,
    )
    .unwrap_err();
    assert_eq!(unknown_self.code, "unknown_agent");

    let merged = agent_registry_ops::dispatch(
        "agent.merge",
        json!({ "agent_id": first, "into_agent_id": second }),
        &store,
    )
    .unwrap();
    assert_eq!(merged.pointer("/gone/reason"), Some(&json!("merged")));
    assert_eq!(merged.pointer("/gone/into_agent_id"), Some(&json!(second)));
    let replay = agent_registry_ops::dispatch(
        "agent.merge",
        json!({ "agent_id": first, "into_agent_id": second }),
        &store,
    )
    .unwrap();
    assert_eq!(replay, merged);

    let workspace_head = agent_registry_ops::dispatch(
        "agent.create",
        json!({
            "role": "workspace_head",
            "name": "Workspace Head",
            "tag": "Coordinates workspace",
            "workspace_id": "workspace-1",
            "residence": residence_json(),
        }),
        &store,
    )
    .unwrap();
    let workspace_head_id = created_agent_id(&workspace_head);
    dispatch_as_operator(
        "agent.set_github_identity",
        json!({
            "agent_id": workspace_head_id,
            "github_identity": {
                "kind": "app",
                "app_id": 42,
                "app_slug": "alfonso",
                "installation_id": 99,
                "credential_ref": "github_app:alfonso",
                "coauthor_line": "Co-authored-by: alfonso[bot] <42+alfonso[bot]@users.noreply.github.com>",
            },
        }),
        &store,
    )
    .unwrap();
    store.insert_activation_marker_for_test(1).unwrap();
    let projects = fixed_projects(&store, Vec::new());
    let roster = agent_registry_ops::dispatch_peer_roster_with_projects(
        json!({ "workspace_id": "workspace-1" }),
        &store,
        &projects,
    )
    .await
    .unwrap();
    assert_eq!(roster["peers"].as_array().unwrap().len(), 1);
    assert_eq!(
        roster.pointer("/peers/0/role"),
        Some(&json!("workspace_head"))
    );
    assert_eq!(
        roster.pointer("/peers/0/github_identity/kind"),
        Some(&json!("app"))
    );
}

#[tokio::test]
async fn workspace_roster_joins_only_projects_placed_in_requested_workspace() {
    let (store, _) = fresh_store("peer-roster-join");
    store.insert_activation_marker_for_test(1).unwrap();
    agent_registry_ops::dispatch(
        "agent.create",
        json!({
            "role": "workspace_head",
            "name": "Workspace Head",
            "tag": "Coordinates workspace",
            "workspace_id": "workspace-1",
            "residence": residence_json(),
        }),
        &store,
    )
    .unwrap();
    let authority = FixedWorkspaceAuthority::new(WorkspaceAuthorityOutcome::Resolved {
        workspace_id: "workspace-1".to_owned(),
    });
    for (name, project_id) in [
        ("Placed One", "project-1"),
        ("Placed Two", "project-2"),
        ("Unplaced", "project-unplaced"),
    ] {
        agent_registry_ops::dispatch_with_authorities(
            "agent.create",
            json!({
                "role": "head",
                "name": name,
                "tag": "Project head",
                "project_id": project_id,
                "residence": residence_json(),
            }),
            &store,
            &authority,
            &FixedAgreement(AuthorityAgreementState::LegacyOnly),
        )
        .unwrap();
    }
    let projects = fixed_projects(
        &store,
        vec![
            enumerated_project("project-1", Some("workspace-1")),
            enumerated_project("project-2", Some("workspace-1")),
            enumerated_project("project-unplaced", None),
        ],
    );

    let roster = agent_registry_ops::dispatch_peer_roster_with_projects(
        json!({ "workspace_id": "workspace-1" }),
        &store,
        &projects,
    )
    .await
    .unwrap();
    let names = roster["peers"]
        .as_array()
        .unwrap()
        .iter()
        .map(|peer| peer["name"].as_str().unwrap())
        .collect::<BTreeSet<_>>();
    assert_eq!(
        names,
        BTreeSet::from(["Placed One", "Placed Two", "Workspace Head"])
    );
    assert!(!names.contains("Unplaced"));
}

#[tokio::test]
async fn enumerate_rows_without_workspace_id_never_match_a_workspace() {
    let (store, _) = fresh_store("peer-roster-absent-workspace");
    store.insert_activation_marker_for_test(1).unwrap();
    let authority = FixedWorkspaceAuthority::new(WorkspaceAuthorityOutcome::Resolved {
        workspace_id: "workspace-1".to_owned(),
    });
    agent_registry_ops::dispatch_with_authorities(
        "agent.create",
        json!({
            "role": "head",
            "name": "Unplaced",
            "tag": "Project head",
            "project_id": "project-unplaced",
            "residence": residence_json(),
        }),
        &store,
        &authority,
        &FixedAgreement(AuthorityAgreementState::LegacyOnly),
    )
    .unwrap();
    let projects = fixed_projects(&store, vec![enumerated_project("project-unplaced", None)]);

    let roster = agent_registry_ops::dispatch_peer_roster_with_projects(
        json!({ "workspace_id": "workspace-1" }),
        &store,
        &projects,
    )
    .await
    .unwrap();
    assert_eq!(roster, json!({ "peers": [] }));
}

#[tokio::test]
async fn enumerate_down_refuses_instead_of_returning_a_partial_workspace_roster() {
    let (store, _) = fresh_store("peer-roster-unavailable");
    store.insert_activation_marker_for_test(1).unwrap();
    agent_registry_ops::dispatch(
        "agent.create",
        json!({
            "role": "workspace_head",
            "name": "Workspace Head",
            "tag": "Coordinates workspace",
            "workspace_id": "workspace-1",
            "residence": residence_json(),
        }),
        &store,
    )
    .unwrap();
    let projects = FixedProjects(Err(UnavailableCause::TargetUnavailable));

    let error = agent_registry_ops::dispatch_peer_roster_with_projects(
        json!({ "workspace_id": "workspace-1" }),
        &store,
        &projects,
    )
    .await
    .unwrap_err();
    assert_eq!(error.code, "workspace_membership_unavailable");
}

#[tokio::test]
async fn peer_roster_pre_activation_empty_reply_shape_is_pinned() {
    let (store, path) = fresh_store("peer-roster-pre-activation");
    await_first_import(&path);
    assert!(!store.agent_registry_activation_marker_exists().unwrap());
    let projects = FixedProjects(Err(UnavailableCause::TargetUnavailable));

    let error = agent_registry_ops::dispatch_peer_roster_with_projects(
        json!({ "workspace_id": "workspace-1" }),
        &store,
        &projects,
    )
    .await
    .unwrap_err();
    assert_eq!(error.code, "registry_not_activated");
    assert_eq!(
        error.message,
        "agent registry replica not active: awaiting_import"
    );
}

#[test]
fn workspace_authority_is_skipped_for_assistants_and_gates_project_roles() {
    let (store, _) = fresh_store("workspace-authority");
    let disabled = FixedWorkspaceAuthority::new(WorkspaceAuthorityOutcome::Disabled);
    agent_registry_ops::dispatch_with_authorities(
        "agent.create",
        create_params("Assistant"),
        &store,
        &disabled,
        &FixedAgreement(AuthorityAgreementState::LegacyOnly),
    )
    .unwrap();
    assert_eq!(disabled.calls.load(Ordering::Relaxed), 0);

    let malformed_role = agent_registry_ops::dispatch_with_authorities(
        "agent.create",
        json!({
            "role": "head",
            "name": "Malformed Head",
            "tag": "Project head",
            "project_id": null,
            "residence": residence_json(),
        }),
        &store,
        &disabled,
        &FixedAgreement(AuthorityAgreementState::LegacyOnly),
    )
    .unwrap_err();
    assert_eq!(malformed_role.code, "invalid_request");

    let invalid_role_shape = agent_registry_ops::dispatch_with_authorities(
        "agent.create",
        json!({
            "role": "head",
            "name": "Malformed Head",
            "tag": "Project head",
            "residence": residence_json(),
        }),
        &store,
        &disabled,
        &FixedAgreement(AuthorityAgreementState::LegacyOnly),
    )
    .unwrap_err();
    assert_eq!(invalid_role_shape.code, "invalid_role_shape");
    assert_eq!(disabled.calls.load(Ordering::Relaxed), 0);

    let retired_wake_field = agent_registry_ops::dispatch_with_authorities(
        "agent.create",
        json!({
            "role": "assistant",
            "name": "Old Wake",
            "tag": "Assistant",
            "wake_policy": { "enabled": true },
            "residence": residence_json(),
        }),
        &store,
        &disabled,
        &FixedAgreement(AuthorityAgreementState::LegacyOnly),
    )
    .unwrap_err();
    assert_eq!(retired_wake_field.code, "invalid_request");

    let project_create = |name: &str, project_id: &str| {
        let mut residence = residence_json();
        residence["address_json"]["session"] = json!("workspace-authority-head");
        json!({
            "role": "head",
            "name": name,
            "tag": "Project head",
            "project_id": project_id,
            "residence": residence,
        })
    };
    let activation_gap = agent_registry_ops::dispatch_with_authorities(
        "agent.create",
        project_create("Head", "project-1"),
        &store,
        &disabled,
        &FixedAgreement(AuthorityAgreementState::LegacyOnly),
    )
    .unwrap_err();
    assert_eq!(activation_gap.code, "activation_gap");

    let unresolved = FixedWorkspaceAuthority::new(WorkspaceAuthorityOutcome::Unresolved);
    let error = agent_registry_ops::dispatch_with_authorities(
        "agent.create",
        project_create("Head", "project-1"),
        &store,
        &unresolved,
        &FixedAgreement(AuthorityAgreementState::LegacyOnly),
    )
    .unwrap_err();
    assert_eq!(error.code, "unresolved_workspace");

    let unavailable = FixedWorkspaceAuthority::new(WorkspaceAuthorityOutcome::Unavailable);
    let error = agent_registry_ops::dispatch_with_authorities(
        "agent.create",
        project_create("Head", "project-1"),
        &store,
        &unavailable,
        &FixedAgreement(AuthorityAgreementState::LegacyOnly),
    )
    .unwrap_err();
    assert_eq!(error.code, "activation_gap");

    let resolved = FixedWorkspaceAuthority::new(WorkspaceAuthorityOutcome::Resolved {
        workspace_id: "workspace-1".to_owned(),
    });
    let created = agent_registry_ops::dispatch_with_authorities(
        "agent.create",
        project_create("Head", "project-1"),
        &store,
        &resolved,
        &FixedAgreement(AuthorityAgreementState::LegacyOnly),
    )
    .unwrap();
    assert_eq!(
        created.pointer("/agent/project_id"),
        Some(&json!("project-1"))
    );
    let project_agent_id = created_agent_id(&created);
    let rename_gap = agent_registry_ops::dispatch(
        "agent.rename",
        json!({ "agent_id": project_agent_id, "name": "New Head" }),
        &store,
    )
    .unwrap_err();
    assert_eq!(rename_gap.code, "activation_gap");
    let renamed = agent_registry_ops::dispatch_with_authorities(
        "agent.rename",
        json!({ "agent_id": project_agent_id, "name": "New Head" }),
        &store,
        &resolved,
        &FixedAgreement(AuthorityAgreementState::LegacyOnly),
    )
    .unwrap();
    assert_eq!(renamed.pointer("/agent/name"), Some(&json!("New Head")));

    // GitHub binding uses the target's session and needs no workspace resolver.
    let github_identity = agent_registry_ops::dispatch(
        "agent.set_github_identity",
        json!({
            "agent_id": project_agent_id,
            "callerHarness": "opencode",
            "callerSession": "workspace-authority-head",
            "github_identity": {
                "kind": "user_token",
                "login": "mc",
                "credential_ref": "github_user:mc",
            },
        }),
        &store,
    )
    .unwrap();
    assert_eq!(
        github_identity.pointer("/github_identity/kind"),
        Some(&json!("user_token"))
    );
}

#[test]
fn github_identity_reads_project_id_and_omits_it_for_unbound_agents() {
    let (store, _) = fresh_store("github-identity");
    let created =
        agent_registry_ops::dispatch("agent.create", create_params("Unbound"), &store).unwrap();
    let agent_id = created_agent_id(&created);

    let unbound = agent_registry_ops::dispatch(
        "agent.github_identity",
        json!({ "agent_id": agent_id }),
        &store,
    )
    .unwrap();
    assert_eq!(unbound, json!({ "github_identity": null }));
    assert!(
        unbound.get("projectId").is_none(),
        "unbound projectId is omitted, never null"
    );

    let authority = FixedWorkspaceAuthority::new(WorkspaceAuthorityOutcome::Resolved {
        workspace_id: "workspace-1".to_owned(),
    });
    let project_bound = agent_registry_ops::dispatch_with_authorities(
        "agent.create",
        json!({
            "role": "head",
            "name": "Project Head",
            "tag": "Project work",
            "project_id": "project-1",
            "residence": residence_json(),
        }),
        &store,
        &authority,
        &FixedAgreement(AuthorityAgreementState::LegacyOnly),
    )
    .unwrap();
    let project_bound = agent_registry_ops::dispatch(
        "agent.github_identity",
        json!({ "agent_id": created_agent_id(&project_bound) }),
        &store,
    )
    .unwrap();
    assert_eq!(project_bound.get("projectId"), Some(&json!("project-1")));

    let app_without_an_installation = dispatch_as_operator(
        "agent.set_github_identity",
        json!({
            "agent_id": agent_id,
            "github_identity": {
                "kind": "app",
                "app_id": 42,
                "app_slug": "alfonso",
                "credential_ref": "github_app:alfonso",
                "coauthor_line": "Co-authored-by: alfonso[bot] <42+alfonso[bot]@users.noreply.github.com>",
            },
        }),
        &store,
    )
    .unwrap();
    assert!(app_without_an_installation["github_identity"]
        .get("installation_id")
        .is_none());
}

#[test]
fn golden_fixture_bytes_are_canonical_and_cover_every_reply_contract() {
    let bytes = include_bytes!("../fixtures/agent-registry/replies.json");
    let fixture: Value = serde_json::from_slice(bytes).unwrap();
    assert_eq!(serde_json::to_vec(&fixture).unwrap(), bytes);

    let cases = fixture["cases"].as_array().unwrap();
    assert_eq!(
        cases.len(),
        32,
        "22 retained pre-cut cases plus 6 production variants, 2 cut-management replies and 2 fleet residence arms"
    );
    let old = json!({ "cases": &cases[..22] });
    use sha2::{Digest, Sha256};
    assert_eq!(
        format!("{:x}", Sha256::digest(serde_json::to_vec(&old).unwrap())),
        "7ad057892ceb180caa361bb8984f6f3b76c306e0f28939349ff72e28df00a17b"
    );
    let pairs = fixture["pairs"].as_array().unwrap();
    assert_eq!(pairs.len(), 23);
    let applied = [
        "agent.resolve",
        "agent.resolve_name",
        "agent.list",
        "agent.avatar_read",
        "agent.peer_roster",
        "agent.github_identity",
        "agent.materialize",
    ];
    for pair in pairs {
        let method = pair["method"].as_str().unwrap();
        let base = &cases[pair["base_case"].as_u64().unwrap() as usize];
        assert_eq!(base["method"], method);
        let is_applied = applied.contains(&method);
        assert_eq!(
            pair["pair_source"],
            if is_applied { "applied" } else { "relay" }
        );
        assert_eq!(
            pair["reply"]["incarnation"],
            if is_applied {
                "0123456789abcdef"
            } else {
                "fedcba9876543210"
            }
        );
        assert_eq!(
            pair["reply"]["generation"],
            if is_applied { 41 } else { 73 }
        );
        let mut unmasked = pair["reply"].clone();
        let top = if method == "agent.github_identity" {
            json!(["agent_generation", "incarnation", "generation"])
        } else {
            json!(["incarnation", "generation"])
        };
        assert_eq!(pair["mask"]["top"], top);
        for key in top.as_array().unwrap() {
            unmasked
                .as_object_mut()
                .unwrap()
                .remove(key.as_str().unwrap());
        }
        let nested = if let Some(row) = unmasked.get_mut("agent") {
            row.as_object_mut().unwrap().remove("agent_generation");
            json!(["agent.agent_generation"])
        } else if let Some(row) = unmasked.get_mut("digest") {
            row.as_object_mut().unwrap().remove("agent_generation");
            json!(["digest.agent_generation"])
        } else if method == "agent.list" {
            for row in unmasked["agents"].as_array_mut().unwrap() {
                row.as_object_mut().unwrap().remove("agent_generation");
            }
            json!(["agents.*.agent_generation"])
        } else {
            json!([])
        };
        assert_eq!(pair["mask"]["nested"], nested);
        assert_eq!(
            serde_json::to_vec(&unmasked).unwrap(),
            serde_json::to_vec(&base["reply"]).unwrap()
        );
    }
    let methods = cases
        .iter()
        .map(|case| case["method"].as_str().unwrap())
        .collect::<BTreeSet<_>>();
    let operation_names = agent_registry_ops::OPERATIONS
        .iter()
        .map(|(name, _)| *name)
        // The shared client fixture also covers the manager-owned fleet query.
        .chain([prefrontal_core_module::fleet_status::OP_FLEET_STATUS])
        .collect::<BTreeSet<_>>();
    assert_eq!(methods, operation_names);

    let row = AgentRow {
        agent_id: "agent-alpha".to_owned(),
        name: "Alpha".to_owned(),
        name_normalization_version: 1,
        tag: "Coordinates work".to_owned(),
        labels: vec![],
        role: AgentRole::Assistant,
        project_id: None,
        workspace_id: None,
        persona_ref: Some("persona/default".to_owned()),
        name_version: 2,
        github_identity: None,
        residence: Some(AgentResidence {
            machine_id: "machine-local".to_owned(),
            harness: ResidenceHarness::OpenCode,
            address_json: r#"{"server":"server-1","session":"session-1","version":1}"#.to_owned(),
            epoch: 7,
            state: ResidenceState::Live,
        }),
        generation: 1,
        created_at_ms: 1_700_000_000_000,
        updated_at_ms: 1_700_000_000_001,
        terminal: None,
    };
    let encoded = agent_registry_ops::encode_agent_digest(&row).unwrap();
    let create_case = cases
        .iter()
        .find(|case| case["method"] == "agent.create")
        .expect("fixture includes agent.create");
    assert_eq!(encoded, create_case["reply"]["agent"]);
}

#[test]
fn production_github_serde_omission_and_null_variants_match_independent_fixtures() {
    use prefrontal_core_store::agent_registry::GithubIdentity;
    let fixture: Value =
        serde_json::from_slice(include_bytes!("../fixtures/agent-registry/replies.json")).unwrap();
    let cases = fixture["cases"].as_array().unwrap();
    for (index, installation_id, client_id) in [
        (22, None, Some("Iv1.testclient")),
        (23, None, None),
        (24, Some(99), Some("Iv1.testclient")),
    ] {
        let identity = GithubIdentity::App {
            app_id: 42, app_slug: "alpha-alfonso".to_owned(), installation_id,
            client_id: client_id.map(str::to_owned), credential_ref: "github_app:alpha-alfonso".to_owned(),
            coauthor_line: "Co-authored-by: alpha-alfonso[bot] <42+alpha-alfonso[bot]@users.noreply.github.com>".to_owned(),
        };
        assert_eq!(
            serde_json::to_value(identity).unwrap(),
            cases[index]["reply"]["github_identity"]
        );
    }
    let user = GithubIdentity::UserToken {
        login: "operator".to_owned(),
        credential_ref: "github_user:operator".to_owned(),
        coauthor_line: None,
    };
    assert_eq!(
        serde_json::to_value(user).unwrap(),
        cases[25]["reply"]["github_identity"]
    );
}

#[test]
fn flip_status_reads_the_durable_row_without_activation() {
    let (store, path) = fresh_store("flip-status");
    let created =
        agent_registry_ops::dispatch("agent.create", create_params("Flipper"), &store).unwrap();
    let agent_id = created_agent_id(&created);
    Connection::open(path)
        .unwrap()
        .execute(
            "INSERT INTO residence_flip(agent_id,flip_id,canonical_input_hash,starting_epoch,source_machine_id,source_harness,source_address_json,destination_machine_id,destination_harness,destination_address_json,mode,phase,started_at_ms,updated_at_ms) VALUES (?1,'flip-1',?2,0,'machine-local','opencode',?3,'machine-local','opencode',?3,'graceful','prepared',10,11)",
            params![
                agent_id,
                "0".repeat(64),
                r#"{"server":"server-1","session":"session-1","version":1}"#,
            ],
        )
        .unwrap();

    let reply = agent_registry_ops::dispatch(
        "agent.flip_status",
        json!({ "agent_id": agent_id, "flip_id": "flip-1" }),
        &store,
    )
    .unwrap();
    assert_eq!(reply["phase"], "prepared");
    assert_eq!(reply["updated_at"], 11);
}

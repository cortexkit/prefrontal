use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use prefrontal_base::agent_identity_relay::{IdentityRelay, RelayFailure};
use prefrontal_core_module::sample_runner::{self, RunnerReply};
use prefrontal_core_store::agent_identity_replica::{
    IdentityAgent, IdentityAvatar, IdentityClaim, IdentitySnapshot, Placement, PlacementSnapshot,
};
use prefrontal_core_store::agent_registry::AgentRole;
use subc_client_rs::test_support::ModuleHarness;
use subc_protocol::{BindIdentity, Principal};

use super::*;
use crate::{CoreHandler, RouteBindRequest, RouteHandle, RouteTarget};

mod app_reads;
mod catalog;
mod configuration;
mod hire_cases;
mod persona;
pub(crate) mod reporting_tree;
mod rootless;
pub(crate) mod start_failure;
mod start_folder;
mod title_cards;

const PROJECT: &str = "project-reef";
const EMPTY_PROJECT: &str = "project-lagoon";
/// Somebody has deleted its folder.
const GONE_PROJECT: &str = "project-sandbar";
const WORKSPACE: &str = "workspace-ocean";
const WORKSPACE_NAME: &str = "Ocean Lab";
const INCARNATION: &str = "0123456789abcdef";
const AT: i64 = 1_700_000_000_000;
const PURPOSE: &str = "Triage new GitHub issues for this project.";
const QUESTION: &str = "Hire a new Fonso named Issue Triage?";
const CONTEXT: &str = "Purpose: Triage new GitHub issues for this project. Tag: issue-triage.";
const WHY: &str = "New issues wait days for a first reply.";

type Samples = BTreeMap<&'static str, Value>;

struct Fixture {
    handler: CoreHandler,
    manager: Arc<ManagerRuntime>,
    root: PathBuf,
    relay: Arc<Relay>,
}

impl Fixture {
    fn new() -> Self {
        let (handler, root) = crate::bind_identity_tests::initialized_handler_at();
        let state = handler.state().unwrap();
        let store = &state.store;
        state.manager.set_work_view_clock_for_tests(AT);
        prefrontal_core_module::identity_test_support::await_first_identity_import(store);
        let identity = IdentitySnapshot {
            incarnation: INCARNATION.into(),
            generation: 1,
            agents: vec![],
            claims: vec![],
        };
        apply(store, &identity);
        store.activate_agent_identity_replica(3).unwrap();
        std::fs::create_dir(root.join("project")).unwrap();
        std::fs::create_dir(root.join("workspace-recheck-remote")).unwrap();
        set_project_roots(store, &root.join("project"));
        approve_project(&state.manager, PROJECT, true);
        let relay = Arc::new(Relay {
            store: store.clone(),
            root: root.clone(),
            identity: Mutex::new(identity),
            create_calls: Default::default(),
            avatar_calls: Default::default(),
            workspace_calls: Default::default(),
            supervisor_served: AtomicBool::new(true),
            supervisor_calls: Mutex::new(Vec::new()),
        });
        state.manager.set_identity_relay(relay.clone());
        Self {
            handler,
            manager: state.manager.clone(),
            root,
            relay,
        }
    }

    fn store(&self) -> &AlfonsoCoreStore {
        &self.relay.store
    }

    fn manager(&self) -> &ManagerRuntime {
        &self.manager
    }

    fn checks<'a>(&'a self, case: &'a str) -> Checks<'a> {
        Checks {
            fixture: self,
            case,
            model_reads: 0.into(),
        }
    }

    async fn publish_default_persona(&self) {
        if self.manager.persona.catalog_consumer().is_none() {
            let use_fixture = self.manager.installed_packages();
            if let Some(pin) = use_fixture.persona_pin(DEFAULT_HEAD_PERSONA) {
                self.store()
                    .reconcile_catalog_selections(
                        prefrontal_core_store::catalog_reconcile::Selections {
                            generation: 1,
                            locked: BTreeMap::from([(
                                pin.name.clone(),
                                pin.incarnation.clone().unwrap(),
                            )]),
                            persona_versions: BTreeMap::from([(
                                pin.name.clone(),
                                pin.version.clone(),
                            )]),
                            ..Default::default()
                        },
                        AT,
                    )
                    .unwrap();
            } else {
                use prefrontal_core_module::persona_selection_test_support::{
                    default_persona_pin, publish_catalog,
                };
                publish_catalog(
                    &self.manager,
                    &self.root,
                    &[default_persona_pin(&self.root)],
                )
                .await;
            }
        }
    }

    fn sql(&self, sql: &str) {
        self.store()
            .with_board_write_for_test(|conn| conn.execute_batch(sql))
            .unwrap();
    }
}

use prefrontal_base::persona::catalog::loader::DEFAULT_HEAD_PERSONA;

fn approve_project(manager: &ManagerRuntime, project: &str, approved: bool) {
    manager.shared_projects_consumer().store(Arc::new(
        prefrontal_base::task_lifecycle::launch_admission::tests::FixtureRootAuthority(
            project.into(),
            Some(approved),
        ),
    ));
}

fn set_project_roots(store: &AlfonsoCoreStore, root: &Path) {
    store
        .replace_agent_placement_from_census(
            &PlacementSnapshot {
                watermark: "hire-app".into(),
                last_success_ms: AT,
                lag_ms: 0,
                projects: [
                    (PROJECT, root.to_owned()),
                    (EMPTY_PROJECT, root.to_owned()),
                    (GONE_PROJECT, root.join("gone")),
                ]
                .into_iter()
                .map(|(project, folder)| Placement {
                    rootless: false,
                    project_id: project.into(),
                    workspace_id: Some(WORKSPACE.into()),
                    roots: vec![folder.to_str().unwrap().into()],
                })
                .collect(),
            },
            &BTreeMap::new(),
            Some(&BTreeMap::from([(WORKSPACE.into(), WORKSPACE_NAME.into())])),
        )
        .unwrap();
}

fn apply(store: &AlfonsoCoreStore, snapshot: &IdentitySnapshot) {
    let epoch = store.begin_agent_identity_sync("hire-app").unwrap();
    store
        .replace_agent_identity_snapshot(snapshot, epoch, AT)
        .unwrap();
}

struct Relay {
    store: Arc<AlfonsoCoreStore>,
    root: PathBuf,
    identity: Mutex<IdentitySnapshot>,
    create_calls: Mutex<BTreeMap<String, usize>>,
    avatar_calls: Mutex<Vec<Value>>,
    workspace_calls: Mutex<BTreeMap<String, usize>>,
    supervisor_served: AtomicBool,
    supervisor_calls: Mutex<Vec<Value>>,
}

impl Relay {
    fn terminal(&self, agent: &str, merged: bool) {
        let mut snapshot = self.identity.lock().unwrap();
        let row = snapshot
            .agents
            .iter_mut()
            .find(|row| row.agent_id == agent)
            .unwrap();
        row.status = if merged { "merged" } else { "retired" }.into();
        row.merged_into = merged.then(|| "agent_00000002".into());
        row.terminal_at_ms = Some(AT + 10);
        row.updated_at_ms = AT + 10;
        row.agent_generation += 1;
        for claim in snapshot
            .claims
            .iter_mut()
            .filter(|claim| claim.agent_id == agent)
        {
            claim.released_at_ms = Some(AT + 10);
        }
        snapshot.generation += 1;
        apply(&self.store, &snapshot);
    }

    fn create(&self, body: Value) -> Result<Value, RelayFailure> {
        let key = body["request_key"].as_str().unwrap();
        let mut calls = self.create_calls.lock().unwrap();
        let count = calls.entry(key.into()).or_default();
        *count += 1;
        if key == "hire:identity-refused" {
            return Err(RelayFailure::Refused(ErrorBody::new(
                "name_taken",
                "Another Alfonso already uses this tag.",
            )));
        }
        if matches!(key, "hire:identity-pending" | "hire:identity-key-conflict")
            || (key == "hire:unversioned-avatar" && *count == 1)
        {
            return Err(RelayFailure::OutcomeUnknown(
                "Entorhinal didn't answer in time.".into(),
            ));
        }
        let mut snapshot = self.identity.lock().unwrap();
        snapshot.generation += 1;
        let text = |field: &str| body[field].as_str().map(str::to_owned);
        let id = text("agent_id").unwrap_or_else(|| format!("agent_{:08x}", snapshot.generation));
        let row = IdentityAgent {
            agent_id: id.clone(),
            name: text("name").unwrap(),
            name_version: 1,
            name_normalization_version: 1,
            tag: text("tag").unwrap(),
            role: match body["role"].as_str().unwrap() {
                "head" => AgentRole::Head,
                "hiree" => AgentRole::Hiree,
                "workspace_head" => AgentRole::WorkspaceHead,
                role => panic!("unexpected role {role}"),
            },
            labels: vec![],
            project_id: text("project_id"),
            workspace_id: text("workspace_id"),
            avatar: matches!(key, "hire:unversioned-avatar" | "hire:avatar-refused").then(|| {
                IdentityAvatar {
                    genome: "cd".repeat(1024),
                    avatar_type: "creature.classic".into(),
                    version: Some(2),
                }
            }),
            github_identity: None,
            supervisor_agent_id: text("supervisor_agent_id"),
            status: "live".into(),
            merged_into: None,
            request_key: Some(key.into()),
            created_at_ms: AT,
            updated_at_ms: AT,
            terminal_at_ms: None,
            agent_generation: 1,
        };
        let claim = IdentityClaim {
            claim_id: snapshot.generation,
            agent_id: id.clone(),
            namespace_kind: "workspace".into(),
            namespace_key: WORKSPACE.into(),
            normalized_name: row.name.to_lowercase(),
            name_normalization_version: 1,
            display_name: row.name.clone(),
            claimed_at_ms: AT,
            released_at_ms: None,
        };
        let mut reply = json!({"agent":{"agent_id": id, "name":row.name, "name_version":1,
            "tag":row.tag, "role":body["role"], "project_id":row.project_id,
            "workspace_id":row.workspace_id, "labels":[], "created_at":AT, "agent_generation":1},
            "incarnation":INCARNATION, "generation":snapshot.generation});
        if body["install"]["persona"]["name"] == DEFAULT_HEAD_PERSONA {
            reply["install"] = json!({"state":"installed", "package":DEFAULT_HEAD_PERSONA,
                "version":body["install"]["persona"]["version"]});
        }
        snapshot.agents.push(row);
        snapshot.claims.push(claim);
        apply(&self.store, &snapshot);
        Ok(reply)
    }

    fn set_avatar(&self, body: Value) -> Result<Value, RelayFailure> {
        let mut calls = self.avatar_calls.lock().unwrap();
        let replay = calls.contains(&body);
        calls.push(body.clone());
        if body["request_key"] == "hire-avatar:avatar-refused" {
            return Err(RelayFailure::Refused(ErrorBody::new(
                "invalid_request",
                "The genome has the wrong length for that avatar type.",
            )));
        }
        let mut snapshot = self.identity.lock().unwrap();
        if !replay {
            let avatar_type = body["type"].as_str().unwrap();
            let agent_id = body["agentId"].as_str().unwrap();
            let agent = snapshot
                .agents
                .iter_mut()
                .find(|row| row.agent_id == agent_id)
                .unwrap();
            agent.avatar = Some(IdentityAvatar {
                genome: body["genome"].as_str().unwrap().into(),
                avatar_type: avatar_type.into(),
                version: Some(body["version"].as_i64().unwrap()),
            });
            agent.agent_generation += 1;
            snapshot.generation += 1;
            apply(&self.store, &snapshot);
            if avatar_type == "creature.wild" {
                return Err(RelayFailure::OutcomeUnknown("lost avatar reply".into()));
            }
        }
        Ok(
            json!({"incarnation":INCARNATION, "generation":snapshot.generation,
             "avatar":{"type":body["type"], "genome":body["genome"], "version":body["version"]}, "applied":true}),
        )
    }

    fn set_supervisor(&self, body: Value) -> Result<Value, RelayFailure> {
        let mut calls = self.supervisor_calls.lock().unwrap();
        let replay = calls.contains(&body);
        calls.push(body.clone());
        let refusal = |code| {
            Err(RelayFailure::Refused(ErrorBody::new(
                code,
                "fixture refusal",
            )))
        };
        let key = body["request_key"].as_str().unwrap();
        match key {
            "cycle" => return refusal("supervisor_cycle"),
            "missing-op" => return refusal("unknown_op"),
            _ => (),
        }
        let mut snapshot = self.identity.lock().unwrap();
        let agent_id = body["agent_id"].as_str().unwrap();
        let supervisor = body["supervisor_agent_id"].as_str();
        let agent = snapshot
            .agents
            .iter()
            .find(|row| row.agent_id == agent_id)
            .unwrap();
        if let Some(supervisor) = supervisor {
            if !snapshot.agents.iter().any(|row| {
                row.agent_id == supervisor
                    && row.role == AgentRole::WorkspaceHead
                    && row.status == "live"
                    && row.workspace_id == agent.workspace_id
            }) {
                return refusal("invalid_supervisor");
            }
        }
        if !replay {
            let agent = snapshot
                .agents
                .iter_mut()
                .find(|row| row.agent_id == agent_id)
                .unwrap();
            agent.supervisor_agent_id = supervisor.map(str::to_owned);
            agent.agent_generation += 1;
            snapshot.generation += 1;
            apply(&self.store, &snapshot);
            if key == "lost-reply" {
                return Err(RelayFailure::OutcomeUnknown("lost supervisor reply".into()));
            }
        }
        Ok(
            json!({"incarnation": INCARNATION, "generation":snapshot.generation, "supervisor_agent_id":supervisor}),
        )
    }
}

#[subc_client_rs::async_trait]
impl IdentityRelay for Relay {
    async fn supervisor_advertised(&self) -> bool {
        self.supervisor_served.load(Ordering::SeqCst)
    }

    async fn call(&self, op: &str, body: Value) -> Result<Value, RelayFailure> {
        match op {
            "agent.create" => self.create(body),
            "catalog.hire_prepare" => {
                assert_eq!(body["package"], DEFAULT_HEAD_PERSONA);
                let prepared = "agent_5f000000000000";
                let hired = self
                    .identity
                    .lock()
                    .unwrap()
                    .agents
                    .iter()
                    .filter(|agent| agent.agent_id.starts_with(prepared))
                    .count();
                Ok(
                    json!({"already":true, "agent_id":format!("{prepared}{:02x}", hired + 2),
                    "persona":{"name":DEFAULT_HEAD_PERSONA,"version":"1.2.3"}}),
                )
            }
            "agent.set_avatar" => self.set_avatar(body),
            "agent.set_supervisor" => self.set_supervisor(body),
            "project.set_default_pack" => Ok(json!({"reason": "no_domain"})),
            "enumerate" => {
                let id = body["workspaceId"].as_str().unwrap();
                let mut calls = self.workspace_calls.lock().unwrap();
                let count = calls.entry(id.into()).or_default();
                *count += 1;
                let failure = if *count > 1 {
                    id.strip_prefix("recheck-").unwrap_or(id)
                } else {
                    id
                };
                let root = self.root.to_str().unwrap();
                let fixture_workspace_root = self.root.join(id);
                let root = match failure {
                    "unset" => None,
                    "remote" | "recheck-remote" if id == "recheck-remote" => Some(
                        self.root
                            .join("workspace-recheck-remote")
                            .to_str()
                            .unwrap()
                            .to_owned(),
                    ),
                    "remote" => Some(self.root.join("absent").to_str().unwrap().to_owned()),
                    _ if id.starts_with("recheck-") => {
                        std::fs::create_dir_all(&fixture_workspace_root).unwrap();
                        Some(fixture_workspace_root.to_str().unwrap().to_owned())
                    }
                    _ => Some(root.to_owned()),
                };
                let approval = if failure == "unapproved" {
                    "pending"
                } else {
                    "approved"
                };
                Ok(
                    json!({"workspaces":[{"workspaceId":id,"root":root,"approval":{"state":approval}}]}),
                )
            }
            _ => panic!("unexpected identity operation {op}"),
        }
    }
}

struct Checks<'a> {
    fixture: &'a Fixture,
    case: &'a str,
    model_reads: AtomicUsize,
}

#[subc_client_rs::async_trait]
impl HireChecks for Checks<'_> {
    async fn model_offered(&self, _: HireHarness, model: &ModelRef) -> Result<bool, String> {
        let recheck = self.model_reads.fetch_add(1, Ordering::SeqCst) != 0;
        Ok(model.model != "unoffered" && !(model.model == "lost-offer" && recheck))
    }

    async fn require_project_folder_approval(
        &self,
        project: &str,
        root: &str,
    ) -> Result<(), HireCheckFailure> {
        LiveChecks(self.fixture.manager())
            .require_project_folder_approval(project, root)
            .await
    }

    async fn approved_workspace_root(&self, workspace: &str) -> Result<String, HireCheckFailure> {
        LiveChecks(self.fixture.manager())
            .approved_workspace_root(workspace)
            .await
    }

    fn activate_persona(&self, agent: &str, operator: Option<&str>) -> Result<(), ErrorBody> {
        LiveChecks(self.fixture.manager()).activate_persona(agent, operator)
    }

    async fn fresh_hire_install_read(
        &self,
        _: std::time::Duration,
    ) -> Result<Arc<prefrontal_base::catalog_install::InstallTarget>, ErrorBody> {
        self.fixture
            .manager()
            .persona
            .catalog_consumer()
            .unwrap()
            .read_install_target()
            .await
            .map_err(|error| ErrorBody::new(error.code, error.message))
    }

    fn installed_packages(&self) -> Arc<prefrontal_base::catalog_install::InstalledPackages> {
        self.fixture.manager().installed_packages()
    }

    async fn initial_catalog_configuration(
        &self,
        persona: &str,
        version: &str,
        launch: &prefrontal_core_store::hire_request::HireLaunch,
        changes: &[prefrontal_core_store::agent_configuration::ConfigurationChange],
    ) -> Result<prefrontal_core_store::agent_configuration::InitialAgentConfiguration, &'static str>
    {
        self.fixture
            .manager()
            .initial_catalog_hire_configuration(persona, version, launch, changes)
            .await
    }

    async fn initial_catalog_review_configuration(
        &self,
        review: &prefrontal_base::agent_hire::catalog::Review,
        launch: &prefrontal_core_store::hire_request::HireLaunch,
        changes: &[prefrontal_core_store::agent_configuration::ConfigurationChange],
    ) -> Result<
        Option<prefrontal_core_store::agent_configuration::InitialAgentConfiguration>,
        &'static str,
    > {
        LiveChecks(self.fixture.manager())
            .initial_catalog_review_configuration(review, launch, changes)
            .await
    }

    async fn initial_local_configuration(
        &self,
        id: &str,
        version: &str,
        source: &prefrontal_base::persona::revision::SourceRevisionPayload,
        launch: &prefrontal_core_store::hire_request::HireLaunch,
        changes: &[prefrontal_core_store::agent_configuration::ConfigurationChange],
    ) -> Result<prefrontal_core_store::agent_configuration::InitialAgentConfiguration, &'static str>
    {
        self.fixture
            .manager()
            .initial_local_agent_configuration(id, version, source, launch, changes)
            .await
    }
}

impl Checks<'_> {
    fn before_runner_start(&self, agent: &str) {
        match self.case {
            "recheck-folder-missing" => {
                std::fs::remove_dir(self.fixture.root.join(self.case)).unwrap()
            }
            "recheck-folder-not-approved" => {
                approve_project(self.fixture.manager(), PROJECT, false)
            }
            "recheck-placement-root-changed" => {
                set_project_roots(self.fixture.store(), &self.fixture.root)
            }
            "recheck-workspace-remote" => {
                std::fs::remove_dir(self.fixture.root.join("workspace-recheck-remote")).unwrap()
            }
            rootless::FAILED => rootless::block_workspace(self.fixture, agent),
            _ => (),
        }
    }
}

/// Compare a `fleet.status` result with its published sample, or write it to the
/// folder that the environment variable `output` names.
fn check_fleet_sample(file: &str, output: &str, mut result: Value) {
    result["token"] = json!("opaque-view-token");
    let bytes = format!("{}\n", serde_json::to_string(&result).unwrap());
    if let Some(output) = std::env::var_os(output).map(PathBuf::from) {
        std::fs::create_dir_all(&output).unwrap();
        std::fs::write(output.join(file), bytes).unwrap();
    } else {
        use sha2::{Digest, Sha256};
        let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/fleet-status-v1");
        assert_eq!(std::fs::read_to_string(dir.join(file)).unwrap(), bytes);
        let sha = format!("{:x}  {file}", Sha256::digest(bytes.as_bytes()));
        assert!(std::fs::read_to_string(dir.join("SHA256SUMS"))
            .unwrap()
            .lines()
            .any(|line| line == sha));
    }
}

fn callosum() -> Principal {
    Principal::Reserved {
        module_id: "callosum".into(),
    }
}

fn request(method: &str, params: Value) -> Value {
    json!({"method":method, "params":params})
}

fn record(samples: &mut Samples, name: &'static str, request: Value, reply: Value) {
    assert!(
        samples
            .insert(name, json!({"request":request, "reply":reply}))
            .is_none(),
        "duplicate sample {name}"
    );
}

#[tokio::test]
async fn hire_app_samples_match_real_handlers() {
    use sha2::{Digest, Sha256};

    let fixture = Fixture::new();
    let _persona =
        prefrontal_core_module::agent_configuration::test_support::use_configuration_fixture(true);
    let mut samples = Samples::new();
    let hired = hire_cases::collect(&fixture, &mut samples).await;
    let head = hired.head.clone();
    app_reads::collect(&fixture, hired, &mut samples).await;
    hire_cases::collect_avatars(&fixture, &mut samples).await;
    rootless::collect(&mut samples).await;
    start_failure::collect(&mut samples).await;
    start_folder::collect_refusals(&fixture, &mut samples).await;
    let paired = hire_cases::collect_paired_desktop_hire(&fixture, &head, &mut samples).await;
    app_reads::collect_paired_desktop(&fixture, &paired, &mut samples).await;
    catalog::capture_project_person_review(&mut samples).await;
    catalog::capture_workspace_person_review(&mut samples).await;
    catalog::capture_review_configuration(&mut samples).await;
    hire_cases::collect_paired_desktop_catalog_hire(&fixture, &head, &mut samples).await;
    title_cards::collect_samples(&fixture, &head, &mut samples).await;
    let mut value = serde_json::to_value(samples).unwrap();
    normalize(&fixture, &mut value);
    let bytes = format!("{}\n", serde_json::to_string_pretty(&value).unwrap());
    let checksum = format!("{:x}  samples.json\n", Sha256::digest(bytes.as_bytes()));
    let directory = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/hire-app-v1");
    let update = std::env::var_os("UPDATE_HIRE_APP_VECTORS").as_deref() == Some("1".as_ref());
    let directory = if update {
        std::env::var_os("HIRE_APP_VECTORS_OUTPUT_DIR")
            .map(PathBuf::from)
            .unwrap_or(directory)
    } else {
        directory
    };
    if update {
        std::fs::create_dir_all(&directory).unwrap();
    }
    for (name, data) in [("samples.json", bytes), ("SHA256SUMS", checksum)] {
        let path = directory.join(name);
        if update {
            // The folder holds a second sample, which another test records.
            let others: String = std::fs::read_to_string(&path)
                .unwrap_or_default()
                .lines()
                .filter(|line| name == "SHA256SUMS" && !line.ends_with("  samples.json"))
                .map(|line| format!("{line}\n"))
                .collect();
            std::fs::write(&path, data + &others).unwrap();
        } else {
            let checked = std::fs::read_to_string(&path).unwrap();
            if name == "SHA256SUMS" {
                assert!(
                    checked.lines().any(|line| line == data.trim_end()),
                    "samples.json checksum drift"
                );
            } else if checked != data {
                let first = checked.lines().zip(data.lines()).position(|(a, b)| a != b);
                panic!("{name} drift at {:?}; stored={:?}, generated={:?}; run with UPDATE_HIRE_APP_VECTORS=1",
                    first.map(|line| line + 1), first.and_then(|line| checked.lines().nth(line)),
                    first.and_then(|line| data.lines().nth(line)));
            }
        }
    }
}

fn normalize(fixture: &Fixture, value: &mut Value) {
    normalize_sample_folders(
        value,
        &fixture.root,
        "/work/hire-app",
        &[
            "project",
            "checkout-on-another-computer",
            "recheck-folder-missing",
            "recheck-folder-not-approved",
            "recheck-placement-root-changed",
            "recheck-model-not-offered",
        ],
    );
    let mut replacements = vec![
        (
            fixture.store().change_feed().incarnation().to_string(),
            "abababababababababababababababab".into(),
        ),
        (
            fixture.manager().fleet_view().snapshot().epoch().to_owned(),
            "bcbcbcbcbcbcbcbc".into(),
        ),
    ];
    // Use the fleet reply from before the retirements: a retired agent's binding is gone.
    for row in [
        "fleet-hired-agents",
        "fleet-reporting-tree",
        "fleet-start-failed",
        "fleet-waiting-for-permission",
        "fleet-computer-replaced",
        "fleet-first-start-failed",
    ]
    .iter()
    .filter_map(|name| value[*name]["reply"]["result"]["agents"].as_array())
    .flatten()
    {
        if let Some(session) = row["residence"]["session"].as_str() {
            let id = row["agentId"]
                .as_str()
                .unwrap()
                .trim_start_matches("agent_");
            replacements.push((session.to_owned(), format!("ses_hire_{id}")));
        }
    }
    fn rewrite(value: &mut Value, key: &str, replacements: &[(String, String)]) {
        match value {
            Value::Object(object) => object
                .iter_mut()
                .for_each(|(key, value)| rewrite(value, key, replacements)),
            Value::Array(values) => values
                .iter_mut()
                .for_each(|v| rewrite(v, key, replacements)),
            Value::String(text) => {
                for (from, to) in replacements {
                    *text = text.replace(from, to);
                }
            }
            Value::Number(number)
                if matches!(key, "resolutionAtMs" | "hostStartedAtMs" | "adoptedAtMs") =>
            {
                if number.as_i64().is_some_and(|time| time > AT + 100) {
                    *value = json!(AT + 2);
                }
            }
            Value::Number(number) if matches!(key, "answeredAt" | "answeredAtMs") => {
                if number.as_i64().is_some_and(|time| time > AT + 100) {
                    *value = json!(AT + 1);
                }
            }
            _ => (),
        }
    }
    rewrite(value, "", &replacements);
}

fn normalize_sample_folders(value: &mut Value, root: &Path, example: &str, folders: &[&str]) {
    // Match complete native paths from the fixture, not arbitrary separators
    // or a scratch-root prefix. Leave unexpected paths visible in the diff.
    let paths = folders
        .iter()
        .map(|folder| (root.join(folder), format!("{example}/{folder}")))
        .collect::<Vec<_>>();
    fn rewrite(value: &mut Value, key: &str, paths: &[(PathBuf, String)]) {
        match value {
            Value::Object(object) => object
                .iter_mut()
                .for_each(|(key, value)| rewrite(value, key, paths)),
            Value::Array(values) => values.iter_mut().for_each(|v| rewrite(v, key, paths)),
            Value::String(text) => {
                for (native, example) in paths {
                    let native = native.to_str().unwrap();
                    match key {
                        "start_folder" | "working_root" | "roots" | "folder" if text == native => {
                            *text = example.clone();
                        }
                        "context" => {
                            for prefix in ["Starts in the folder", "It starts in the folder"] {
                                let line = format!("{prefix} {native}.");
                                if text.split('\n').any(|part| part == line) {
                                    let portable = format!("{prefix} {example}.");
                                    *text = text
                                        .split('\n')
                                        .map(|part| if part == line { &portable } else { part })
                                        .collect::<Vec<_>>()
                                        .join("\n");
                                }
                            }
                        }
                        "detail" => {
                            if let Some(tail) = text.strip_prefix(native) {
                                if tail.starts_with(" isn't one of this project's folders ") {
                                    *text = format!("{example}{tail}");
                                }
                            }
                        }
                        _ => {}
                    }
                }
            }
            _ => {}
        }
    }
    rewrite(value, "", &paths);
}

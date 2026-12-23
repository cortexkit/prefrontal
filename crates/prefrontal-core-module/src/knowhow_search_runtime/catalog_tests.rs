use super::*;

mod placed_packages;
#[cfg(feature = "test-support")]
mod plugin_inventory_tests;
use prefrontal_base::{
    catalog_blob::{digest, BlobCache, CatalogWire},
    catalog_consumer::CatalogConsumer,
};
use prefrontal_core_module::projects_consumer::ProjectResolveVia;
use prefrontal_core_store::{
    agent_configuration::{
        AgentConfigurationItem, ApplyAgentConfiguration, ConfigurationActor,
        ConfigurationItemChange,
    },
    agent_registry::{AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState},
};
use std::{future::pending, sync::Mutex};

const OVERLAP: &str = "@cortexkit/fixture-extra";
const WITHDRAWN: &str = "@example/hello-skill";
const DEPENDENCY: &str = "@cortexkit/dependency-only";
const QUERY: &str = "fixture-knowhow";

struct InstallWire(Mutex<Value>);

#[async_trait::async_trait]
impl CatalogWire for InstallWire {
    async fn call(&self, method: &str, _: Value) -> Result<Vec<u8>, CatalogRefusal> {
        assert_eq!(method, "catalog.install_generation");
        Ok(serde_json::to_vec(&*self.0.lock().unwrap()).unwrap())
    }
}

fn archive(members: &[(&str, &[u8])]) -> Vec<u8> {
    let mut bytes = Vec::new();
    for (name, body) in members {
        let mut header = [0u8; 512];
        header[..name.len()].copy_from_slice(name.as_bytes());
        header[124..136].copy_from_slice(format!("{:011o}\0", body.len()).as_bytes());
        header[156] = b'0';
        header[257..265].copy_from_slice(b"ustar\x0000");
        header[148..156].fill(b' ');
        let sum: usize = header.iter().map(|byte| usize::from(*byte)).sum();
        header[148..156].copy_from_slice(format!("{sum:06o}\0 ").as_bytes());
        bytes.extend(header);
        bytes.extend_from_slice(body);
        bytes.resize(bytes.len().div_ceil(512) * 512, 0);
    }
    bytes.resize(bytes.len() + 1024, 0);
    bytes
}

fn seed_package(cache_dir: &Path, template: &Value, name: &str, root: bool) -> Value {
    let body = format!("Catalog body for {name}\n");
    seed_text(cache_dir, template, name, root, &body)
}

fn seed_text(cache_dir: &Path, template: &Value, name: &str, root: bool, body: &str) -> Value {
    let mut pin = template.clone();
    let version = pin["version"].as_str().unwrap();
    let manifest = serde_json::to_vec(&json!({
        "schema": "ck-package/v1", "name": name, "version": version,
        "kind": "skill", "summary": format!("{QUERY}: catalog summary for {name}"),
        "license": "MIT", "source": "https://example.test/skill",
        "requires": {"capabilities": [], "packages": {}},
        "files": [{"path": "SKILL.md", "sha256": digest(body.as_bytes()), "bytes": body.len()}],
        "body": {"entry": "SKILL.md", "audience": "developer", "scripts": []}
    }))
    .unwrap();
    let archive = archive(&[("ck.json", &manifest), ("SKILL.md", body.as_bytes())]);
    for (key, bytes) in [("manifest_sha256", manifest), ("archive_sha256", archive)] {
        let hash = digest(&bytes);
        std::fs::write(cache_dir.join(&hash), bytes).unwrap();
        pin[key] = json!(hash);
    }
    pin["name"] = json!(name);
    pin["root"] = json!(root);
    pin
}

struct Fixture {
    state: CoreState,
    wire: Arc<InstallWire>,
    route: RouteContext,
    agent_id: String,
    connection_file: PathBuf,
}

fn seed_route(
    state: &CoreState,
    root: &Path,
    project_id: &str,
    session: &str,
) -> (String, RouteContext) {
    let machine = state.store.ensure_local_machine_binding().unwrap();
    let agent_id = state
        .store
        .create_agent_row(&CreateAgentRow {
            name: session.into(),
            tag: session.into(),
            role: AgentRole::Head,
            project_id: Some(project_id.into()),
            workspace_id: None,
            persona_ref: None,
            residence: AgentResidence {
                machine_id: machine.machine_id,
                harness: ResidenceHarness::OpenCode,
                address_json: json!({"server":"knowhow-server","session":session,"version":1})
                    .to_string(),
                epoch: 0,
                state: ResidenceState::Live,
            },
            created_at_ms: 1,
        })
        .unwrap()
        .agent_id;
    let route = RouteContext::from_project_stamp(
        root.to_path_buf(),
        "opencode".into(),
        session.into(),
        RouteSurface::Management,
        1,
        ProjectStampOutcome::Resolved {
            project_id: project_id.into(),
            via: ProjectResolveVia::Registered,
        },
        0,
        false,
    );
    (agent_id, route)
}

impl Fixture {
    fn new() -> Self {
        let (handler, root) = crate::bind_identity_tests::initialized_handler_at();
        let state = handler.state().unwrap();
        drop(handler);
        let mut state = Arc::try_unwrap(state).ok().unwrap();
        let cache_dir = root.join("catalog-blobs");
        std::fs::create_dir_all(&cache_dir).unwrap();
        let records: Vec<Value> = serde_json::from_str(include_str!(
            "../../../../test-vectors/catalog-install-target-v1/status.json"
        ))
        .unwrap();
        let bytes = records
            .iter()
            .find(|record| record["case"] == "active_withdrawn")
            .unwrap()["reply_bytes"]
            .as_str()
            .unwrap();
        let mut envelope: Value = serde_json::from_str(bytes).unwrap();
        let install = &mut envelope["result"];
        let first_party = &install["active"]["closure"][0];
        let withdrawn = &install["active"]["closure"][1];
        assert_eq!(withdrawn["name"], WITHDRAWN);
        let pins = [
            seed_package(&cache_dir, first_party, OVERLAP, true),
            seed_package(&cache_dir, withdrawn, WITHDRAWN, true),
            seed_package(&cache_dir, first_party, DEPENDENCY, false),
        ];
        install["locked"] = json!(pins
            .iter()
            .map(|pin| json!({"name": pin["name"], "incarnation": pin["incarnation"]}))
            .collect::<Vec<_>>());
        install["active"]["closure"] = json!(pins);
        let wire = Arc::new(InstallWire(Mutex::new(envelope)));
        state.catalog = Some(Arc::new(CatalogConsumer::new(
            wire.clone(),
            BlobCache::new(cache_dir),
        )));

        let (agent_id, route) =
            seed_route(&state, &root, "pj-catalog-knowhow", "ses_catalog_knowhow");

        let file = root.join(".cortexkit/skills/fixture-extra");
        std::fs::create_dir_all(&file).unwrap();
        std::fs::write(
            file.join("SKILL.md"),
            format!(
                "---\nname: Fixture\ndescription: {QUERY} file summary\n---\nFile skill body.\n"
            ),
        )
        .unwrap();
        Self {
            state,
            wire,
            route,
            agent_id,
            connection_file: root.join("subc.json"),
        }
    }

    fn catalog(&self) -> &CatalogConsumer {
        self.state.catalog.as_deref().unwrap()
    }

    async fn publish(&self) {
        self.catalog().read_install_target().await.unwrap();
        assert!(self
            .catalog()
            .installed_packages()
            .generation_id()
            .is_some());
    }

    async fn request(&self, surface: Surface, operation: &str, params: Value) -> HandlerOutcome {
        handle_knowhow(
            surface,
            operation,
            params,
            Some(&self.route),
            None,
            pending(),
            &self.state,
            &self.connection_file,
        )
        .await
    }

    async fn get(&self, id: &str) -> HandlerOutcome {
        self.request(Surface::Rpc, "get", json!({"id": id})).await
    }

    async fn search(&self) -> Value {
        response(
            self.request(Surface::Tool, "search", json!({"query": QUERY}))
                .await,
        )
    }

    fn turn_off_skill(&self, id: &str) {
        self.state
            .store
            .apply_agent_configuration(ApplyAgentConfiguration {
                agent_id: &self.agent_id,
                persona_id: "swe-head",
                persona_incarnation: None,
                expected_revision: 0,
                updated_at_ms: 2,
                updated_by: ConfigurationActor::Person,
                request_key: "fixture-skill-off",
                changes: &[ConfigurationItemChange::Set(AgentConfigurationItem {
                    kind: ConfigurationItemKind::Skill,
                    item_id: id.into(),
                    incarnation: None,
                    checked: false,
                    delivery: None,
                    served_by: None,
                    unticked_tools: None,
                    settings: None,
                })],
            })
            .unwrap();
    }
}

fn response(outcome: HandlerOutcome) -> Value {
    match outcome {
        HandlerOutcome::Response(bytes) => serde_json::from_slice(&bytes).unwrap(),
        HandlerOutcome::Error { code, message }
        | HandlerOutcome::ErrorWithDetail { code, message, .. } => panic!("{code}: {message}"),
        _ => panic!("expected a knowhow response"),
    }
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn plugin_knowhow_search_and_fetch_follow_live_grants_without_a_plan_change() {
    use prefrontal_base::skill_inventory::{Delivery, Lookup};
    use prefrontal_core_module::agent_configuration::test_support::{
        use_head_tools_port, use_plugin_fixture, PlexusPluginCatalog,
    };
    use prefrontal_core_store::agent_configuration::ConfigurationDelivery;
    use prefrontal_core_store::runner_head::RunnerHeadBinding;
    use std::{cell::Cell, rc::Rc};

    const TAG: &str = "plugin:cortexkit.notion/v1";
    const PACKAGE: &str = "@cortexkit/plugin-notion";
    const ID: &str = "tool-plugin-cortexkit-notion-v1";
    let mut fixture = Fixture::new();
    let plexus = PlexusPluginCatalog::new(json!({"tools": []}));
    let mut manager = (*fixture.state.manager).clone();
    use_head_tools_port(&mut manager, plexus.clone());
    fixture.state.manager = Arc::new(manager);
    fixture
        .state
        .store
        .register_head_session_scope(&fixture.agent_id, 1)
        .unwrap();
    let root = &fixture.route.route_origin_path;
    let colliding = root.join(".agents/skills").join(ID);
    std::fs::create_dir_all(&colliding).unwrap();
    std::fs::write(
        colliding.join("SKILL.md"),
        "---\nname: Local guide\ndescription: A different source\n---\nThe local bundle.",
    )
    .unwrap();
    let (other, other_route) = seed_route(
        &fixture.state,
        root,
        "pj-other-knowhow",
        "ses_other_knowhow",
    );
    let before = json!({"system_text_items":[]});
    for (agent, route) in [(&fixture.agent_id, &fixture.route), (&other, &other_route)] {
        fixture
            .state
            .store
            .record_typed_runner_head_plan_mode(
                &RunnerHeadBinding {
                    agent_id: agent.clone(),
                    runner_module: "runner".into(),
                    harness: "opencode".into(),
                    native_session: route.session.clone(),
                    project_root: root.to_string_lossy().into(),
                    model: json!({}),
                    plan: before.clone(),
                    plan_identity: "initial".into(),
                    host_started_at_ms: None,
                    adopted_at_ms: None,
                },
                false,
                1,
            )
            .unwrap();
    }
    fixture
        .state
        .store
        .apply_agent_configuration(ApplyAgentConfiguration {
            agent_id: &fixture.agent_id,
            persona_id: "swe-head",
            persona_incarnation: None,
            expected_revision: 0,
            updated_at_ms: 2,
            updated_by: ConfigurationActor::Person,
            request_key: "fixture-old-guide-pin",
            changes: &[ConfigurationItemChange::Set(AgentConfigurationItem {
                kind: ConfigurationItemKind::Plugin,
                item_id: PACKAGE.into(),
                incarnation: None,
                checked: true,
                delivery: Some(ConfigurationDelivery::Pinned),
                served_by: None,
                unticked_tools: None,
                settings: None,
            })],
        })
        .unwrap();
    let granted = Rc::new(Cell::new(true));
    let enabled = granted.clone();
    let hidden = Rc::new(Cell::new(false));
    let package_unavailable = hidden.clone();
    let calls = Rc::new(Cell::new((0, 0)));
    let seen = calls.clone();
    let owner = fixture.agent_id.clone();
    let _grant = use_plugin_fixture(move |request| {
        let state = if request["params"]["agent_id"] == owner && enabled.get() {
            "granted"
        } else {
            "none"
        };
        match request["method"].as_str() {
            Some("plugin_access.list") => {
                Ok(json!({"result":{"plugins":[{"package":PACKAGE,"tag":TAG,"state":state}]}}))
            }
            Some("plugin_access.get") => Ok(json!({"result":{"state":state}})),
            Some("plugin_skills.list") => {
                let (lists, reads) = seen.get();
                seen.set((lists + 1, reads));
                let mut listing =
                    plugin_listing(if state == "granted" && !package_unavailable.get() {
                        vec![plugin_row(
                            PACKAGE,
                            "producer-notion-guide",
                            "Notion workspace",
                            true,
                        )]
                    } else {
                        Vec::new()
                    });
                if state == "granted" && package_unavailable.get() {
                    listing["result"]["unavailable_sources"] = json!([{
                        "kind":"plugin_package", "package":PACKAGE, "reason_code":"source_unavailable"
                    }]);
                }
                Ok(listing)
            }
            Some("plugin_skills.read") => {
                let (lists, reads) = seen.get();
                seen.set((lists, reads + 1));
                assert_eq!(state, "granted");
                assert_eq!(request["params"]["id"], "producer-notion-guide");
                assert_eq!(request["params"]["revision"], "manifest-1");
                Ok(plugin_file(PACKAGE, "Start with the team index."))
            }
            _ => panic!("unexpected plugin access request: {request}"),
        }
    });
    let request = |route, operation, params| {
        handle_knowhow(
            Surface::Tool,
            operation,
            params,
            Some(route),
            None,
            pending(),
            &fixture.state,
            &fixture.connection_file,
        )
    };
    let query = json!({"query":"Notion workspace"});
    let search = |route| request(route, "search", query.clone());
    let get = |route| request(route, "get", json!({"id":ID}));
    let ids = |outcome| {
        response(outcome)["structuredContent"]["ids"]
            .as_array()
            .unwrap()
            .clone()
    };
    assert!(ids(search(&fixture.route).await).contains(&json!(ID)));
    assert_eq!(calls.get(), (1, 0));
    let listed = KnowhowInventory::load(
        &fixture.state.manager,
        &fixture.agent_id,
        Some(root),
        &fixture.catalog().installed_packages(),
    )
    .await
    .unwrap();
    let listed = listed.inventory();
    let Lookup::Visible(guide) = listed.lookup(ID) else {
        panic!("the listed guide must own its legacy key")
    };
    assert_eq!(guide.guide_key.as_deref(), Some(ID));
    assert_eq!(guide.view.saved_override, Some(Delivery::Pinned));
    assert_eq!(listed.reference_for(guide), ID);
    let file_id = listed
        .rows()
        .find(|row| row.file_alias.as_deref() == Some(ID))
        .unwrap()
        .view
        .id
        .as_str();
    assert!(!ids(search(&other_route).await).contains(&json!(ID)));
    assert_eq!(response(get(&other_route).await)["isError"], true);
    let fetched = response(get(&fixture.route).await);
    let text = fetched["content"][0]["text"].as_str().unwrap();
    assert_eq!(text, "Start with the team index.");
    hidden.set(true);
    skill_refusal(fixture.get(ID).await, "skill_source_unavailable");
    granted.set(false);
    let found = ids(search(&fixture.route).await);
    assert!(!found.contains(&json!(ID)));
    assert!(found.contains(&json!(file_id)));
    skill_refusal(fixture.get(ID).await, "skill_source_unavailable");
    assert!(response(fixture.get(file_id).await)["result"]
        .as_str()
        .unwrap()
        .ends_with("The local bundle."));
    assert_eq!(calls.get(), (9, 1));
    assert!(plexus.reads.lock().unwrap().is_empty());
    let binding = fixture
        .state
        .store
        .runner_head_binding(&fixture.agent_id)
        .unwrap()
        .unwrap();
    assert_eq!(binding.plan, before);
    assert!(!fixture
        .state
        .store
        .catalog_plan_is_pending(&fixture.agent_id)
        .unwrap());
}

#[cfg(feature = "test-support")]
fn plugin_source(package: &str) -> Value {
    json!({"kind":"plugin_package", "package":package, "plugin_title": package})
}

#[cfg(feature = "test-support")]
fn plugin_row(package: &str, id: &str, title: &str, guide: bool) -> Value {
    json!({"id":id,"name":"same-name","description":"Read the workspace", "title":title,
        "guide":guide,"source":plugin_source(package)})
}

#[cfg(feature = "test-support")]
fn plugin_listing(skills: Vec<Value>) -> Value {
    json!({"result":{"revision":"manifest-1", "skills":skills,"unavailable_sources":[]}})
}

#[cfg(feature = "test-support")]
fn plugin_file(package: &str, text: &str) -> Value {
    use sha2::{Digest, Sha256};
    json!({"result":{"source":plugin_source(package),"text":text,"size":text.len(),
        "digest":format!("{:x}", Sha256::digest(text))}})
}

/// Synthetic grants in the `plugin_access` reply format, checked against their sums.
#[cfg(feature = "test-support")]
fn sample_plugin_access() -> (Value, Value, Value) {
    use sha2::{Digest, Sha256};
    const SUMS: &str =
        include_str!("../../../../test-vectors/plexus-plugin-knowhow-1219/SHA256SUMS");
    let files: [(&str, &[u8]); 3] = [
        (
            "plugin-access-list.json",
            include_bytes!(
                "../../../../test-vectors/plexus-plugin-knowhow-1219/plugin-access-list.json"
            ),
        ),
        (
            "plugin-access-get-linear.json",
            include_bytes!(
                "../../../../test-vectors/plexus-plugin-knowhow-1219/plugin-access-get-linear.json"
            ),
        ),
        (
            "plugin-access-get-notion.json",
            include_bytes!(
                "../../../../test-vectors/plexus-plugin-knowhow-1219/plugin-access-get-notion.json"
            ),
        ),
    ];
    for (name, bytes) in files {
        let line = format!("{:x}  {name}", Sha256::digest(bytes));
        assert!(SUMS.lines().any(|sum| sum == line), "{name} changed");
    }
    let [list, linear, notion] = files.map(|(_, bytes)| serde_json::from_slice(bytes).unwrap());
    (list, linear, notion)
}

/// Service Connections' recorded `tool.catalog` exchange for a plugin tool
/// read by a code program, checked against its sum.
#[cfg(feature = "test-support")]
fn plugin_codemode_v2_catalog() -> Value {
    use sha2::{Digest, Sha256};
    let bytes = include_bytes!(
        "../../../../test-vectors/plexus-reader-checks/plugin-codemode-v2/catalog.json"
    );
    let sums =
        include_str!("../../../../test-vectors/plexus-reader-checks/plugin-codemode-v2/SHA256SUMS");
    assert_eq!(
        sums.trim_end(),
        format!("{:x}  catalog.json", Sha256::digest(bytes))
    );
    serde_json::from_slice(bytes).unwrap()
}

/// A grant made after a search reaches the next search on both the head's
/// scope and the recorded scope of a program it runs.
#[cfg(feature = "test-support")]
#[tokio::test]
async fn two_plugin_grants_reach_knowhow_search_and_fetch_on_head_and_program_routes() {
    use prefrontal_core_module::agent_configuration::test_support::{
        use_head_tools_port, use_plugin_fixture, PlexusPluginCatalog,
    };
    use prefrontal_core_store::runner_head::RunnerHeadBinding;

    const PLUGINS: [(&str, &str, &str, &str); 2] = [
        (
            "@cortexkit/plugin-linear",
            "plugin:cortexkit.linear/v1",
            "tool-plugin-cortexkit-linear-v1",
            "Linear",
        ),
        (
            "@cortexkit/plugin-notion",
            "plugin:cortexkit.notion/v1",
            "tool-plugin-cortexkit-notion-v1",
            "Notion",
        ),
    ];
    const SESSION: &str = "ses_plugin_guide_example";
    let (list, get_linear, get_notion) = sample_plugin_access();
    let sample = plugin_codemode_v2_catalog();

    let mut fixture = Fixture::new();
    let plexus = PlexusPluginCatalog::new(sample["reply"].clone());
    let mut manager = (*fixture.state.manager).clone();
    use_head_tools_port(&mut manager, plexus.clone());
    fixture.state.manager = Arc::new(manager);
    let root = fixture.route.route_origin_path.clone();
    let machine = fixture.state.store.ensure_local_machine_binding().unwrap();
    let agent = fixture
        .state
        .store
        .create_agent_row(&CreateAgentRow {
            name: "Reader".into(),
            tag: "reader".into(),
            role: AgentRole::Head,
            project_id: Some("pj-example".into()),
            workspace_id: None,
            persona_ref: None,
            residence: AgentResidence {
                machine_id: machine.machine_id,
                harness: ResidenceHarness::OpenCode2,
                address_json: json!({"session": SESSION, "project_root": root}).to_string(),
                epoch: 3,
                state: ResidenceState::Live,
            },
            created_at_ms: 1,
        })
        .unwrap()
        .agent_id;
    fixture
        .state
        .store
        .register_head_session_scope(&agent, 3)
        .unwrap();
    fixture
        .state
        .store
        .record_typed_runner_head_plan_mode(
            &RunnerHeadBinding {
                agent_id: agent.clone(),
                runner_module: "thalamus-harness".into(),
                harness: "opencode2".into(),
                native_session: SESSION.into(),
                project_root: root.to_string_lossy().into(),
                model: json!({}),
                plan: json!({"system_text_items":[]}),
                plan_identity: "initial".into(),
                host_started_at_ms: None,
                adopted_at_ms: None,
            },
            false,
            1,
        )
        .unwrap();
    let owner = agent.clone();
    // Before the grant the list shows neither plugin; the grant lands after
    // the first search, and the next search must see it.
    let granted = std::rc::Rc::new(std::cell::Cell::new(false));
    let switched = granted.clone();
    let _grant = use_plugin_fixture(move |request| {
        assert_eq!(request["params"]["agent_id"], owner.as_str());
        if !switched.get() {
            return match request["method"].as_str() {
                Some("plugin_access.list") => Ok(json!({"result": {"plugins": []}})),
                Some("plugin_skills.list") => Ok(plugin_listing(Vec::new())),
                _ => panic!("unexpected plugin request: {request}"),
            };
        }
        match (
            request["method"].as_str(),
            request["params"]["package"].as_str(),
        ) {
            (Some("plugin_access.list"), _) => Ok(list.clone()),
            (Some("plugin_access.get"), Some("@cortexkit/plugin-linear")) => Ok(get_linear.clone()),
            (Some("plugin_access.get"), Some("@cortexkit/plugin-notion")) => Ok(get_notion.clone()),
            (Some("plugin_skills.list"), _) => Ok(plugin_listing(
                PLUGINS
                    .into_iter()
                    .flat_map(|(package, _, _, name)| {
                        [
                            plugin_row(package, name, "Workspace", true),
                            plugin_row(
                                package,
                                &format!("{name}-member"),
                                "Workspace member",
                                false,
                            ),
                        ]
                    })
                    .collect(),
            )),
            (Some("plugin_skills.read"), _) => {
                let id = request["params"]["id"].as_str().unwrap();
                let (package, _, _, name) = PLUGINS
                    .into_iter()
                    .find(|(_, _, _, name)| id == *name || id == format!("{name}-member"))
                    .unwrap();
                Ok(plugin_file(package, &format!("{name} content: {id}")))
            }
            _ => panic!("unexpected plugin access request: {request}"),
        }
    });

    // The direct route: the daemon stamps the Fonso's head scope.
    let scope = fixture
        .state
        .store
        .session_scope_for_agent(&agent)
        .unwrap()
        .unwrap();
    let mut head_route = fixture.route.clone();
    head_route.harness = "opencode2".into();
    head_route.session = SESSION.into();
    head_route.classified_project_id = Some("pj-example".into());
    head_route.scope = Some(
        serde_json::from_value(json!({
            "owner": {"kind": "reserved", "module_id": PREFRONTAL_MODULE_ID},
            "ref": scope.scope_ref, "scope_epoch": scope.scope_epoch, "kind": "head",
            "owner_authorized": true, "attributes": {"agent_id": agent},
        }))
        .unwrap(),
    );
    // The program route: Basal carries the call on the recorded ephemeral
    // program scope, stamped with this Fonso.
    let mut program_route = fixture.route.clone();
    let mut program_scope = sample["route"]["scope"].clone();
    program_scope["attributes"]["agent_id"] = json!(agent);
    program_route.scope = Some(serde_json::from_value(program_scope).unwrap());
    program_route.carrier =
        Some(serde_json::from_value(sample["route"]["principal"].clone()).unwrap());
    program_route.principal = Some("reserved:basal".into());
    program_route.session = "fixture-run".into();
    program_route.classified_project_id = Some("pj-example".into());
    program_route.harness = String::new();

    let before = outcome_json(
        handle_knowhow(
            Surface::Tool,
            "search",
            json!({"query": "Notion"}),
            Some(&head_route),
            None,
            pending(),
            &fixture.state,
            &fixture.connection_file,
        )
        .await,
    );
    assert!(
        !before
            .to_string()
            .contains("tool-plugin-cortexkit-notion-v1"),
        "{before}"
    );
    granted.set(true);

    let mut missing = Vec::new();
    for (label, route) in [("head", &head_route), ("program", &program_route)] {
        for (_, _, id, name) in PLUGINS {
            let request = |operation, params| {
                handle_knowhow(
                    Surface::Tool,
                    operation,
                    params,
                    Some(route),
                    None,
                    pending(),
                    &fixture.state,
                    &fixture.connection_file,
                )
            };
            let found = outcome_json(request("search", json!({"query": name})).await);
            if !found["structuredContent"]["ids"]
                .as_array()
                .is_some_and(|ids| ids.contains(&json!(id)))
            {
                missing.push(format!("{label} search {name}: {found}"));
            }
            let fetched = outcome_json(request("get", json!({"id": id})).await);
            let text = fetched["content"][0]["text"].as_str().unwrap_or_default();
            if fetched["isError"] != false || text != format!("{name} content: {name}") {
                missing.push(format!("{label} fetch {id}: {fetched}"));
            }
        }
    }
    assert!(missing.is_empty(), "{missing:#?}");
    assert!(plexus.reads.lock().unwrap().is_empty());
}

/// A knowhow outcome as JSON, a refusal included, so one run can report
/// every route and operation that went wrong.
#[cfg(feature = "test-support")]
fn outcome_json(outcome: HandlerOutcome) -> Value {
    match outcome {
        HandlerOutcome::Response(bytes) => serde_json::from_slice(&bytes).unwrap(),
        HandlerOutcome::Error { code, message }
        | HandlerOutcome::ErrorWithDetail { code, message, .. } => {
            json!({"refused": code, "message": message})
        }
        _ => json!({"refused": "unexpected outcome"}),
    }
}

fn skill_refusal(outcome: HandlerOutcome, expected: &str) {
    let (HandlerOutcome::Error { code, .. } | HandlerOutcome::ErrorWithDetail { code, .. }) =
        outcome
    else {
        panic!("expected knowhow refusal {expected}");
    };
    assert_eq!(code, expected);
}

#[tokio::test]
async fn off_catalog_skill_masks_all_package_aliases_but_not_the_colliding_row() {
    let fixture = Fixture::new();
    skill_refusal(fixture.get(OVERLAP).await, "skill_source_unavailable");
    fixture.publish().await;
    for alias in ["cortexkit--fixture-extra", OVERLAP, "fixture-extra"] {
        assert!(response(fixture.get(alias).await)["result"]
            .as_str()
            .unwrap()
            .contains("Catalog body for @cortexkit/fixture-extra"));
    }

    fixture.turn_off_skill(OVERLAP);
    for alias in ["cortexkit--fixture-extra", OVERLAP, "fixture-extra"] {
        skill_refusal(fixture.get(alias).await, "skill_not_available");
    }

    let search = fixture.search().await;
    let text = search["content"][0]["text"].as_str().unwrap();
    assert!(text.contains("example--hello-skill —"), "{text}");
    assert!(!text.contains(OVERLAP), "{text}");
    assert!(!text.contains("cortexkit--fixture-extra"), "{text}");
    let file_id = search["structuredContent"]["ids"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .find(|id| prefrontal_base::skill_inventory::is_row_id_key(id))
        .unwrap();
    assert!(response(fixture.get(file_id).await)["result"]
        .as_str()
        .unwrap()
        .ends_with("File skill body.\n"));
    assert!(std::path::Path::new(file_id).file_name().unwrap() != file_id);

    let installed = fixture.catalog().installed_packages();
    assert!(installed
        .pins()
        .any(|pin| pin.name == DEPENDENCY && !pin.root));
    let listed = KnowhowInventory::load(
        &fixture.state.manager,
        &fixture.agent_id,
        Some(&fixture.route.route_origin_path),
        &installed,
    )
    .await
    .unwrap();
    let packages: Vec<_> = listed
        .inventory()
        .rows()
        .filter(|row| row.visible())
        .filter_map(|row| row.catalog_package.as_deref())
        .collect();
    assert_eq!(packages, [WITHDRAWN]);
    assert!(!text.contains("dependency-only"), "{text}");
    skill_refusal(fixture.get(DEPENDENCY).await, "skill_source_unavailable");
}

#[tokio::test]
async fn off_file_skill_is_hidden_in_get_and_search_only_for_the_configured_alfonso() {
    use prefrontal_test_support::NATIVE_USER_HOME_ENV;

    let scratch_home = prefrontal_test_support::ScratchDir::new("knowhow-file-skill-home");
    let _guard = knowhow::TEST_ENV_LOCK.lock().unwrap();
    struct RestoreHome(Option<std::ffi::OsString>);
    impl Drop for RestoreHome {
        fn drop(&mut self) {
            match self.0.take() {
                Some(home) => std::env::set_var(NATIVE_USER_HOME_ENV, home),
                None => std::env::remove_var(NATIVE_USER_HOME_ENV),
            }
        }
    }
    let _home = RestoreHome(std::env::var_os(NATIVE_USER_HOME_ENV));
    std::env::set_var(NATIVE_USER_HOME_ENV, scratch_home.path());

    const ID: &str = "fixture-extra";
    let mut fixture = Fixture::new();
    let root = fixture.connection_file.parent().unwrap();
    let skill = root.join(".cortexkit/skills/fixture-extra/SKILL.md");
    let original = std::fs::read(&skill).unwrap();
    // Hide one id regardless of where a bundle with that id is found.
    let global = scratch_home.join(".agents/skills/fixture-extra");
    std::fs::create_dir_all(&global).unwrap();
    std::fs::write(global.join("SKILL.md"), &original).unwrap();
    let (other, other_route) = seed_route(
        &fixture.state,
        root,
        "pj-other-knowhow",
        "ses_other_knowhow",
    );
    assert_ne!(other, fixture.agent_id);
    fixture.state.catalog = None;

    assert!(response(fixture.get(ID).await)["result"]
        .as_str()
        .unwrap()
        .ends_with("File skill body.\n"));
    prefrontal_core_module::persona_selection_test_support::seed_applied_head_persona(
        &fixture.state.store,
        &fixture.agent_id,
    );
    fixture.turn_off_skill(ID);
    skill_refusal(fixture.get(ID).await, "skill_not_available");
    let search = fixture.search().await;
    assert!(!search["content"][0]["text"]
        .as_str()
        .unwrap()
        .contains("id=fixture-extra\t"));

    fixture.route = other_route;
    assert!(response(fixture.get(ID).await)["result"]
        .as_str()
        .unwrap()
        .ends_with("File skill body.\n"));
    assert!(fixture.search().await["structuredContent"]["ids"]
        .as_array()
        .unwrap()
        .contains(&json!(ID)));
    assert_eq!(std::fs::read(skill).unwrap(), original);
}

#[tokio::test]
async fn a_fonso_that_runs_on_another_computer_gets_no_skill_from_this_one() {
    use prefrontal_core_store::entorhinal_residence::EntorhinalResidence;

    let mut fixture = Fixture::new();
    fixture.state.catalog = None;
    assert!(response(fixture.get("fixture-extra").await)["result"].is_string());
    fixture
        .state
        .store
        .record_entorhinal_residence(&EntorhinalResidence {
            agent_id: fixture.agent_id.clone(),
            status: "held_elsewhere".into(),
            holder: Some("another-computer".into()),
            holder_box: None,
            holder_name: None,
            epoch: 2,
            observed_at_ms: 1,
        })
        .unwrap();
    skill_refusal(fixture.get("fixture-extra").await, "agent_held_elsewhere");
}

#[tokio::test]
async fn withdrawn_installed_skill_keeps_its_notice_in_get_and_search() {
    let fixture = Fixture::new();
    fixture.publish().await;
    let search = fixture.search().await;
    let search = search["content"][0]["text"].as_str().unwrap();
    let get = response(fixture.get(WITHDRAWN).await);
    let get = get["result"].as_str().unwrap();
    for reply in [search, get] {
        let notice = reply.lines().next().unwrap();
        let notice: Value =
            serde_json::from_str(notice.strip_prefix("catalog notice: ").unwrap()).unwrap();
        assert_eq!(notice["code"], "catalog_pin_withdrawn");
        assert_eq!(notice["name"], WITHDRAWN);
        assert_eq!(notice["state"], "withdrawn");
        assert!(!reply.contains("catalog: degraded"));
    }
    assert!(search.contains("example--hello-skill —"));
    assert!(get.contains("Catalog body for @example/hello-skill"));
}

#[tokio::test]
async fn ranked_search_leaves_out_a_package_whose_publisher_cannot_be_verified() {
    let query = json!({"query": "cortexkit--fixture-extra"});
    for rejected in [false, true] {
        let fixture = Fixture::new();
        if rejected {
            fixture.wire.0.lock().unwrap()["result"]["active"]["closure"][0]["publisher"] =
                Value::Null;
        }
        fixture.publish().await;
        let installed = fixture.catalog().installed_packages();
        assert!(installed
            .skill_description(OVERLAP)
            .unwrap()
            .contains(OVERLAP));
        let reply = response(
            fixture
                .request(Surface::Tool, "search", query.clone())
                .await,
        );
        let ids = reply["structuredContent"]["ids"].as_array().unwrap();
        if rejected {
            assert!(!ids.contains(&json!("cortexkit--fixture-extra")), "{reply}");
            assert!(ids.contains(&json!("example--hello-skill")), "{reply}");
        } else {
            assert_eq!(
                ids.first(),
                Some(&json!("cortexkit--fixture-extra")),
                "{reply}"
            );
        }
    }
}

#[tokio::test]
async fn degraded_projection_does_not_serve_removed_skill_from_blocked_candidate() {
    let fixture = Fixture::new();
    fixture.publish().await;
    fixture.turn_off_skill(OVERLAP);
    {
        let mut envelope = fixture.wire.0.lock().unwrap();
        let install = &mut envelope["result"];
        let mut ready = install["active"].clone();
        let pin = ready["closure"][0].clone();
        let version = &pin["version"];
        ready["state"] = json!("ready");
        ready["generation_id"] = json!("ig-knowhow-blocked");
        ready["pinned_status"] = json!([{
            "name": OVERLAP, "version": version, "state": "revoked", "reason": "Fixture block"
        }]);
        install["ready"] = json!([ready]);
        install["locked"]
            .as_array_mut()
            .unwrap()
            .retain(|entry| entry["name"] != OVERLAP);
        install["active"]["state"] = json!("degraded");
        install["active"]["error"] = json!({
            "code": "pinned_revoked", "name": OVERLAP, "version": version, "reason": "Fixture block"
        });
    }
    fixture.publish().await;
    assert!(!fixture
        .catalog()
        .installed_packages()
        .pins()
        .any(|pin| pin.name == OVERLAP));
    skill_refusal(fixture.get(OVERLAP).await, "skill_source_unavailable");
    let search = fixture.search().await;
    let get = response(fixture.get(WITHDRAWN).await);
    for reply in [
        search["content"][0]["text"].as_str().unwrap(),
        get["result"].as_str().unwrap(),
    ] {
        assert!(reply
            .starts_with("catalog: degraded; serving the last active generation where safe.\n"));
        assert!(reply.contains("catalog notice: {"));
        assert!(!reply.contains(OVERLAP));
    }
}

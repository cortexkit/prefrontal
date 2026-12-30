//! Real replies about a Fonso's skills: configuration reads, saves, refusals,
//! watch hints, and what the Fonso finds when it looks a skill up. Row ids and
//! revisions depend on this run's scratch folders, so the recorded samples
//! replace them with fixed ones and keep the order the handler gives.

use super::*;
use cortexkit_store_types::StorageBackend;
use prefrontal_core_module::agent_configuration::test_support::use_plugin_fixture;
use prefrontal_core_module::bus::event_readers::EventReader;
use prefrontal_core_module::projects_consumer::{ProjectResolveVia, ProjectStampOutcome};
use prefrontal_core_store::agent_configuration::{
    AgentConfigurationItem, ApplyAgentConfiguration, ConfigurationActor, ConfigurationDelivery,
    ConfigurationItemChange, ConfigurationItemKind,
};
use sha2::{Digest, Sha256};
use std::cell::Cell;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::rc::Rc;
use std::time::Duration;
use subc_protocol::scope::{ScopeKind, ScopeStamp};

const UPDATE: &str = "UPDATE_AGENT_CONFIGURATION_SKILLS_VECTORS";
const TEST: &str = "skill_inventory_read_samples_match_real_handlers";
const CHANGES_UPDATE: &str = "UPDATE_AGENT_CONFIGURATION_SKILL_CHANGES_VECTORS";
const CHANGES_TEST: &str = "skill_inventory_change_samples_match_real_handlers";
const PLUGIN: &str = "@local/plugin-teamdocs";
const TAG: &str = "plugin:local.teamdocs/v1";
const COMMIT: &str = "1111111111111111111111111111111111111111";
const MEETING_NOTES: &str = "github:cortexkit/skills#meeting-notes";

#[test]
fn skill_inventory_read_samples_match_real_handlers() {
    in_own_home(module_path!(), TEST, UPDATE, capture);
}

pub(super) fn write_skill(folder: &Path, name: &str, title: &str, description: &str) -> PathBuf {
    let path = folder.join(".agents/skills").join(name);
    fs::create_dir_all(&path).unwrap();
    let file = path.join("SKILL.md");
    fs::write(
        &file,
        format!("---\nname: {name}\ntitle: {title}\ndescription: {description}\n---\nExample.\n"),
    )
    .unwrap();
    fs::set_permissions(&file, fs::Permissions::from_mode(0o644)).unwrap();
    path
}

/// Mark a folder the way the GitHub skill installer does, and return the hash
/// of what it holds.
pub(super) fn mark_as_github_install(folder: &Path, reference: &str) -> String {
    let hash = |bytes: &[u8]| format!("{:x}", Sha256::digest(bytes));
    let listing = format!(
        "100644 {} SKILL.md\n",
        hash(&fs::read(folder.join("SKILL.md")).unwrap())
    );
    let content = hash(listing.as_bytes());
    fs::write(
        folder.join(".prefrontal-github-skill.json"),
        json!({"name": reference, "commit": COMMIT, "content_sha256": content}).to_string(),
    )
    .unwrap();
    content
}

/// The person's shared skills and one project skill that has the same name as a
/// shared one.
fn write_world(home: &Path, fixture: &Fixture) {
    write_skill(
        home,
        "fixture-skill",
        "Fixture Skill",
        "The persona needs it.",
    );
    let installed = write_skill(home, "meeting-notes", "Meeting Notes", "Write short notes.");
    mark_as_github_install(&installed, MEETING_NOTES);
    write_skill(
        home,
        "release-notes",
        "Release Notes",
        "The shared version.",
    );
    write_skill(
        &fixture.root.join("project"),
        "release-notes",
        "Release Notes",
        "This project's version.",
    );
}

/// Service Connections with one plugin that has a guide and another skill.
#[derive(Clone, Default)]
struct Plexus {
    /// A package whose skills it can't read.
    unread: Rc<Cell<Option<&'static str>>>,
    down: Rc<Cell<bool>>,
    /// The listing's revision, when it isn't the first one.
    revision: Rc<Cell<Option<&'static str>>>,
    /// The revision that takes effect during the next listing.
    changes_to: Rc<Cell<Option<&'static str>>>,
    lists: Rc<Cell<usize>>,
}

impl Plexus {
    fn serve(&self) -> impl Drop {
        let plexus = self.clone();
        use_plugin_fixture(move |request| {
            if plexus.down.get() {
                return Err("Service Connections is down".into());
            }
            Ok(plexus.answer(request))
        })
    }

    fn answer(&self, request: &Value) -> Value {
        let source =
            json!({"kind":"plugin_package", "package": PLUGIN, "plugin_title": "Team Docs"});
        match request["method"].as_str().unwrap() {
            "plugin_access.list" => json!({"result":{"plugins":[
                {"package": PLUGIN, "tag": TAG, "title": "Team Docs", "state": "granted"},
            ]}}),
            "plugin_access.get" => json!({"result":{"state": "granted"}}),
            "plugin_skills.list" => {
                self.lists.set(self.lists.get() + 1);
                if let Some(revision) = self.changes_to.take() {
                    self.revision.set(Some(revision));
                }
                if let Some(package) = self.unread.get() {
                    return json!({"result":{"revision":"some", "skills": [], "unavailable_sources": [
                        {"kind":"plugin_package", "package": package, "reason_code":"source_unavailable"},
                    ]}});
                }
                let skills = json!([
                    {"id":"team-docs-guide", "name":"team-docs", "title":"Team Docs", "description":"How to use Team Docs.", "guide":true, "source": source},
                    {"id":"team-docs-pages", "name":"write-pages", "title":"Write Pages", "description":"Write a page in Team Docs.", "guide":false, "source": source},
                ]);
                json!({"result":{"revision": self.revision.get().unwrap_or("all"), "skills": skills, "unavailable_sources": []}})
            }
            "plugin_skills.read" => {
                assert_eq!(request["params"]["id"], "team-docs-guide");
                let text = "Search Team Docs before you write a new page.\n";
                json!({"result":{"source": source, "text": text, "size": text.len(),
                    "digest": format!("{:x}", Sha256::digest(text))}})
            }
            method => panic!("the skill samples must not call {method}"),
        }
    }
}

/// Hire the Fonso the samples are about, before anything is saved for it.
async fn hire(fixture: &Fixture, key: &'static str) -> String {
    let hired = hire_cases::capture(
        fixture,
        &mut Samples::new(),
        key,
        &hire_cases::route("ck-desktop", true, false),
        hire_params(key, json!({"project_id": PROJECT})),
        RunnerReply::Accept,
    )
    .await;
    let agent = hired["agent_id"]
        .as_str()
        .unwrap_or_else(|| panic!("{hired}"))
        .to_owned();
    fixture
        .store()
        .with_board_write_for_test(|conn| {
            conn.execute(
                "DELETE FROM agent_configuration WHERE agent_id=?1",
                [&agent],
            )
        })
        .unwrap();
    agent
}

/// The first install read after a start, with this version of the persona.
fn apply_install_read(store: &AlfonsoCoreStore, version: &str) {
    let persona = DEFAULT_HEAD_PERSONA.to_owned();
    store
        .reconcile_catalog_selections(
            prefrontal_core_store::catalog_reconcile::Selections {
                generation: 3,
                locked: [(persona.clone(), "41".repeat(16))].into(),
                persona_versions: [(persona, version.to_owned())].into(),
                ..Default::default()
            },
            AT,
        )
        .unwrap();
}

/// The handler with a local desktop and a paired phone connected to it.
async fn connect(handler: &crate::CoreHandler) -> (ModuleHarness, RouteHandle, RouteHandle) {
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let desktop = module
        .bind_route(crate::operator_app_authority::desktop_bind_request(
            12,
            "ck-desktop",
            "skills-desktop",
        ))
        .await;
    let phone = module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(13, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                BindIdentity::new("fed-phone:sample", "skills-phone"),
            )
            .with_principal(callosum()),
        )
        .await;
    (module, desktop, phone)
}

fn row<'a>(reply: &'a Value, title: &str, label: &str) -> &'a Value {
    reply["result"]["skillInventory"]["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["title"] == title && row["source"]["label"] == label)
        .unwrap_or_else(|| panic!("no {title} from {label} in {reply}"))
}

fn choice(id: &str, delivery: Option<ConfigurationDelivery>) -> ConfigurationItemChange {
    ConfigurationItemChange::Set(AgentConfigurationItem {
        kind: ConfigurationItemKind::Skill,
        item_id: id.into(),
        incarnation: None,
        checked: delivery.is_some(),
        delivery,
        served_by: None,
        unticked_tools: None,
        settings: None,
    })
}

/// Give rows and revisions fixed values. The rows of the first read get their
/// ids by title and source, and a row that appears later gets the next one.
struct FixedIds {
    rows: BTreeMap<String, String>,
    revisions: BTreeMap<String, String>,
    /// Starts each revision, so two files never share one.
    file: char,
}

impl FixedIds {
    fn new(first: &Value, file: char) -> Self {
        let mut fixed = Self {
            rows: BTreeMap::new(),
            revisions: BTreeMap::new(),
            file,
        };
        fixed.learn(first);
        fixed
    }

    fn learn(&mut self, reply: &Value) {
        let Some(items) = reply["result"]["skillInventory"]["items"].as_array() else {
            return;
        };
        let mut rows = items
            .iter()
            .map(|row| {
                (
                    row["title"].as_str().unwrap().to_lowercase(),
                    row["source"]["label"].as_str().unwrap().to_owned(),
                    row["id"].as_str().unwrap().to_owned(),
                )
            })
            .collect::<Vec<_>>();
        rows.sort();
        for (_, _, id) in rows {
            let next = self.rows.len() + 1;
            assert!(next < 16);
            self.rows
                .entry(id)
                .or_insert_with(|| format!("skill/v1/{}", format!("{next:x}").repeat(64)));
        }
    }

    fn apply(&mut self, sample: &mut Value) {
        self.learn(&sample["reply"]);
        for revision in [
            "/request/params/skillInventoryRevision",
            "/reply/result/skillInventory/revision",
        ] {
            if let Some(Value::String(revision)) = sample.pointer_mut(revision) {
                let next = self.revisions.len() + 1;
                assert!(next < 16);
                let next = format!("{}{next:x}", self.file).repeat(32);
                *revision = self
                    .revisions
                    .entry(revision.clone())
                    .or_insert(next)
                    .clone();
            }
        }
        // The same ids also name skills in requests, in the lists for older
        // apps and in what a lookup finds.
        edit_strings(sample, &mut |text| {
            for (id, fixed) in &self.rows {
                if text.contains(id) {
                    *text = text.replace(id, fixed);
                }
            }
        });
        // The handler sorts rows by title and id.
        if let Some(rows) = sample["reply"]
            .pointer_mut("/result/skillInventory/items")
            .and_then(Value::as_array_mut)
        {
            rows.sort_by_key(|row| {
                (
                    row["title"].as_str().unwrap().to_lowercase(),
                    row["id"].as_str().unwrap().to_owned(),
                )
            });
        }
    }
}

fn edit_strings(value: &mut Value, edit: &mut impl FnMut(&mut String)) {
    match value {
        Value::String(text) => edit(text),
        Value::Array(values) => values
            .iter_mut()
            .for_each(|value| edit_strings(value, edit)),
        Value::Object(members) => members
            .values_mut()
            .for_each(|value| edit_strings(value, edit)),
        _ => {}
    }
}

/// Check one recorded file and its checksum, or write both to the folder that
/// the `update` variable names.
fn check_file(update: &str, name: &str, sums: &str, samples: &Samples) {
    let bytes = format!("{}\n", serde_json::to_string_pretty(samples).unwrap());
    let checksum = format!("{:x}  {name}\n", Sha256::digest(bytes.as_bytes()));
    for (name, data) in [(name, bytes), (sums, checksum)] {
        if let Some(directory) = std::env::var_os(update).map(PathBuf::from) {
            fs::create_dir_all(&directory).unwrap();
            fs::write(directory.join(name), data).unwrap();
        } else {
            assert_eq!(
                fs::read_to_string(recorded().join(name)).unwrap(),
                data,
                "{name} drift"
            );
        }
    }
}

fn recorded() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/agent-configuration-skills-v1")
}

async fn capture() {
    let home = PathBuf::from(std::env::var_os("HOME").unwrap());
    let fixture = Fixture::new();
    let _catalog = use_configuration_fixture(true);
    write_world(&home, &fixture);
    let plexus = Plexus::default();
    let _plugins = plexus.serve();
    let agent = hire(&fixture, "skill-inventory-identity").await;
    let agent = agent.as_str();
    let (mut module, desktop, phone) = connect(&fixture.handler).await;
    let read = json!({"agentId": agent});
    let mut raw = Samples::new();

    let first =
        app_reads::capture(&mut module, desktop, &mut raw, "skills", READ, read.clone()).await;
    let mut fixed = FixedIds::new(&first, 'a');
    for (title, label) in [
        ("Fixture Skill", "Shared folder"),
        ("Meeting Notes", "CortexKit · Shared folder"),
        ("Release Notes", "Shared folder"),
        ("Release Notes", "This project"),
        ("Team Docs", "Team Docs · Plugin package"),
        ("Write Pages", "Team Docs · Plugin package"),
    ] {
        assert!(row(&first, title, label)["id"]
            .as_str()
            .unwrap()
            .starts_with("skill/v1/"));
    }
    assert_eq!(
        row(&first, "Fixture Skill", "Shared folder")["reasonCode"],
        "persona_required"
    );
    let inventory = &first["result"]["skillInventory"];
    assert_eq!(inventory["unavailableSources"], json!([]));
    assert!(first["result"].get("skillInventoryRevision").is_none());

    // One choice of each kind, saved under the ids the reply gave.
    let id = |title, label| row(&first, title, label)["id"].as_str().unwrap().to_owned();
    let changes = [
        choice(
            &id("Meeting Notes", "CortexKit · Shared folder"),
            Some(ConfigurationDelivery::Pinned),
        ),
        choice(
            &id("Team Docs", "Team Docs · Plugin package"),
            Some(ConfigurationDelivery::Pinned),
        ),
        choice(&id("Release Notes", "Shared folder"), None),
        choice(
            &id("Release Notes", "This project"),
            Some(ConfigurationDelivery::Search),
        ),
    ];
    fixture
        .store()
        .apply_agent_configuration(ApplyAgentConfiguration {
            agent_id: agent,
            persona_id: DEFAULT_HEAD_PERSONA,
            persona_incarnation: None,
            expected_revision: 0,
            updated_at_ms: AT,
            updated_by: ConfigurationActor::Person,
            request_key: "skill-inventory-choices",
            changes: &changes,
        })
        .unwrap();
    let chosen = app_reads::capture(
        &mut module,
        desktop,
        &mut raw,
        "skills_chosen",
        READ,
        read.clone(),
    )
    .await;
    let effective = |title, label| row(&chosen, title, label)["effective"].clone();
    assert_eq!(
        effective("Meeting Notes", "CortexKit · Shared folder"),
        "pinned"
    );
    assert_eq!(effective("Release Notes", "Shared folder"), "off");
    assert_eq!(effective("Release Notes", "This project"), "search");
    assert_ne!(
        chosen["result"]["skillInventory"]["revision"],
        inventory["revision"]
    );

    let paired = app_reads::capture(
        &mut module,
        phone,
        &mut raw,
        "skills_chosen_paired",
        READ,
        read.clone(),
    )
    .await;
    assert_eq!(paired, chosen);

    plexus.unread.set(Some(PLUGIN));
    let partial = app_reads::capture(
        &mut module,
        desktop,
        &mut raw,
        "skills_plugin_unread",
        READ,
        read.clone(),
    )
    .await;
    plexus.unread.set(None);
    plexus.down.set(true);
    let outage = app_reads::capture(
        &mut module,
        desktop,
        &mut raw,
        "skills_connections_down",
        READ,
        read.clone(),
    )
    .await;
    plexus.down.set(false);
    for reply in [&partial, &outage] {
        assert_eq!(
            reply["result"]["skillInventory"]["unavailableSources"][0]["kind"],
            "plugin_package"
        );
    }
    module.shutdown().await;

    let samples = raw
        .into_iter()
        .map(|(name, mut sample)| {
            fixed.apply(&mut sample);
            (name, sample)
        })
        .collect::<Samples>();
    let text = json!(samples).to_string();
    assert!(
        !text.contains(home.to_str().unwrap()) && !text.contains(fixture.root.to_str().unwrap())
    );
    check_file(UPDATE, "samples.json", "SHA256SUMS", &samples);
}

#[test]
fn skill_inventory_change_samples_match_real_handlers() {
    in_own_home(
        module_path!(),
        CHANGES_TEST,
        CHANGES_UPDATE,
        capture_changes,
    );
}

/// One Fonso's page as both apps use it, with the phone watching throughout.
struct Page {
    handler: crate::CoreHandler,
    module: ModuleHarness,
    desktop: RouteHandle,
    phone: RouteHandle,
    watch: u64,
    agent: String,
    project: PathBuf,
    samples: Samples,
    /// The recorded cases in the order they happened.
    cases: Vec<&'static str>,
}

impl Page {
    async fn open(
        handler: crate::CoreHandler,
        agent: &str,
        project: PathBuf,
        revision: i64,
    ) -> Self {
        let (mut module, desktop, phone) = connect(&handler).await;
        let watch = super::super::request(WATCH, json!({"agentId": agent}));
        let watch = module
            .send_request(phone, serde_json::to_vec(&watch).unwrap())
            .await;
        assert_eq!(
            app_reads::watch_frame(&mut module, phone, watch).await,
            json!({"kind":"resync", "agentId":agent, "revision":revision})
        );
        Self {
            handler,
            module,
            desktop,
            phone,
            watch,
            agent: agent.into(),
            project,
            samples: Samples::new(),
            cases: Vec::new(),
        }
    }

    fn state(&self) -> Arc<crate::CoreState> {
        self.handler.state().unwrap()
    }

    fn record(&mut self, name: &'static str, request: Value, reply: Value) {
        record(&mut self.samples, name, request, reply);
        self.cases.push(name);
    }

    /// Send one request. `hint` is the configuration revision of the watch hint
    /// it must cause, and without one the watch must stay quiet until the reply.
    async fn call(
        &mut self,
        route: RouteHandle,
        method: &str,
        params: &Value,
        hint: Option<i64>,
    ) -> Value {
        let body = serde_json::to_vec(&super::super::request(method, params.clone())).unwrap();
        let call = self.module.send_request(route, body).await;
        let mut reply = None;
        let mut hinted = hint.is_none();
        while reply.is_none() || !hinted {
            let frame = tokio::time::timeout(Duration::from_secs(10), self.module.next_frame())
                .await
                .unwrap_or_else(|_| panic!("{params}: reply={reply:?} hinted={hinted}"))
                .unwrap();
            let body: Value = serde_json::from_slice(&frame.body).unwrap();
            if (frame.header.channel, frame.header.corr) == (route.channel, call) {
                reply = Some(body);
            } else {
                assert!(!hinted, "unexpected watch frame: {body}");
                assert_eq!(body, self.changed(hint.unwrap()));
                hinted = true;
            }
        }
        reply.unwrap()
    }

    fn changed(&self, revision: i64) -> Value {
        json!({"kind":"changed", "agentId":self.agent, "revision":revision})
    }

    async fn read(&mut self, name: Option<&'static str>, hint: Option<i64>) -> Value {
        let params = json!({"agentId": self.agent});
        let reply = self.call(self.desktop, READ, &params, hint).await;
        assert!(reply["result"].is_object(), "{reply}");
        let paired = self.call(self.phone, READ, &params, None).await;
        assert_eq!(paired, reply, "both apps read the same page");
        if let Some(name) = name {
            self.record(name, super::super::request(READ, params), reply.clone());
        }
        reply
    }

    /// Save from the phone when `paired`, else from the desktop.
    async fn save(
        &mut self,
        name: Option<&'static str>,
        paired: bool,
        params: &Value,
        hint: Option<i64>,
    ) -> Value {
        let route = if paired { self.phone } else { self.desktop };
        let reply = self.call(route, CONFIGURE, params, hint).await;
        if let Some(revision) = hint {
            assert_eq!(reply, json!({"result":{"revision": revision}}));
        }
        if let Some(name) = name {
            self.record(
                name,
                super::super::request(CONFIGURE, params.clone()),
                reply.clone(),
            );
        }
        reply
    }

    /// Save a batch that must be refused, and check that it stored nothing.
    async fn refuse(
        &mut self,
        name: Option<&'static str>,
        paired: bool,
        params: &Value,
        code: &str,
    ) {
        let before = self.stored();
        let reply = self.save(name, paired, params, None).await;
        assert_eq!(reply["code"], code, "{reply}");
        assert_eq!(self.stored(), before, "a refused batch stores nothing");
        let key = params["requestKey"].as_str().unwrap();
        let outcome = self
            .state()
            .store
            .agent_configuration_outcome(&self.agent, key);
        assert!(outcome.unwrap().is_none());
    }

    /// Everything a save can change: skills, flows, options and the plan's mark.
    fn stored(&self) -> String {
        let store = &self.state().store;
        format!(
            "{:?} {:?}",
            store.agent_configuration_with_options(&self.agent).unwrap(),
            store.catalog_plan_is_pending(&self.agent).unwrap(),
        )
    }

    /// Record a hint the watch sent on its own.
    async fn hint(&mut self, name: &'static str, revision: i64) {
        let hint = app_reads::watch_frame(&mut self.module, self.phone, self.watch).await;
        assert_eq!(hint, self.changed(revision));
        self.record_watch(name, json!({"changed": hint}));
    }

    fn record_watch(&mut self, name: &'static str, reply: Value) {
        let request = super::super::request(WATCH, json!({"agentId": self.agent}));
        self.record(name, request, reply);
    }

    async fn quiet(&mut self) {
        let frame =
            tokio::time::timeout(Duration::from_millis(200), self.module.next_frame()).await;
        assert!(frame.is_err(), "unexpected frame: {frame:?}");
    }

    async fn plugin_skills_changed(&self) {
        let event = json!({"agent_id": self.agent, "revision": "an event is only a hint"});
        self.state()
            .manager
            .plugin_skills_changed(event.to_string().as_bytes())
            .await
            .unwrap();
    }

    /// What the Fonso gets when it calls its own `knowhow` tool.
    async fn knowhow(&mut self, name: Option<&'static str>, arguments: Value) -> Value {
        let state = self.state();
        let binding = state
            .store
            .runner_head_binding(&self.agent)
            .unwrap()
            .unwrap();
        let mut route = RouteContext::from_project_stamp(
            self.project.clone(),
            binding.harness,
            binding.native_session,
            crate::RouteSurface::ToolProvider,
            1,
            ProjectStampOutcome::Resolved {
                project_id: PROJECT.into(),
                via: ProjectResolveVia::Registered,
            },
            0,
            false,
        );
        let mut scope = ScopeStamp::new(
            Principal::Reserved {
                module_id: prefrontal_core::MODULE_ID.into(),
            },
            "0123456789abcdef0123456789abcdef",
            1,
            ScopeKind::Head,
        );
        scope.attributes.agent_id = Some(self.agent.clone());
        route.scope = Some(scope);
        let outcome = crate::knowhow_search_runtime::handle_knowhow_tool_call(
            &state,
            &route,
            arguments.clone(),
            Path::new("unused"),
            None,
            std::future::pending(),
        )
        .await;
        let HandlerOutcome::Response(body) = outcome else {
            panic!("knowhow did not answer {arguments}");
        };
        let reply: Value = serde_json::from_slice(&body).unwrap();
        if let Some(name) = name {
            let request = json!({"tool":"knowhow", "arguments":arguments});
            self.record(name, request, reply.clone());
        }
        reply
    }

    async fn opens(&mut self, name: Option<&'static str>, id: &str) -> String {
        let reply = self.knowhow(name, json!({"id": id})).await;
        assert_eq!(reply["isError"], false, "{id}: {reply}");
        reply["content"][0]["text"].as_str().unwrap().to_owned()
    }

    async fn refuses(&mut self, name: Option<&'static str>, id: &str, code: &str) {
        let reply = self.knowhow(name, json!({"id": id})).await;
        assert_eq!(reply["isError"], true, "{id}: {reply}");
        assert_eq!(reply["structuredContent"]["code"], code, "{id}: {reply}");
    }

    /// The lines about skills in the prompt this Fonso runs with.
    fn prompt(&self) -> Vec<String> {
        let state = self.state();
        prompt(&state.store, &state.manager, &self.agent)
    }

    /// Give the Fonso the prompt its saved choices ask for.
    async fn run_saved_choices(&self) {
        sample_runner::run_saved_choices(&self.state().manager, &self.agent)
            .await
            .unwrap();
    }
}

fn prompt(store: &AlfonsoCoreStore, manager: &ManagerRuntime, agent: &str) -> Vec<String> {
    use prefrontal_base::fetch_plan::head_selection::{applied_head_plan, HeadSelection};
    use prefrontal_base::fetch_plan::plan::composed_tool_names;
    use prefrontal_core_module::forwarding_provider::system_text::TextModel;

    let binding = store.runner_head_binding(agent).unwrap().unwrap();
    let plan = applied_head_plan(store, &binding).unwrap();
    let scope = store.session_scope_for_agent(agent).unwrap().unwrap();
    let model = TextModel {
        provider: "anthropic".into(),
        id: "claude-opus-4-7".into(),
        variant: None,
    };
    let tools = composed_tool_names(&plan, prefrontal_core::MODULE_ID)
        .map(str::to_owned)
        .collect::<Vec<_>>();
    let (text, _) = manager
        .head_persona_system_text(
            agent,
            &scope,
            &model,
            &tools,
            HeadSelection::from_plan(&plan).unwrap().as_ref(),
        )
        .unwrap_or_else(|error| panic!("{}: {}", error.code, error.message));
    text.lines()
        .filter(|line| line.contains("knowhow(id="))
        .map(str::to_owned)
        .collect()
}

fn pick(page: &Value, (title, label): (&str, &str), delivery: &str) -> Value {
    json!({"kind":"skill", "id":row(page, title, label)["id"], "delivery":delivery})
}

fn batch(page: &Value, agent: &str, key: &str, changes: Value) -> Value {
    let page = &page["result"];
    let mut params = patch(agent, page["revision"].as_i64().unwrap(), key, changes);
    params["skillInventoryRevision"] = page["skillInventory"]["revision"].clone();
    params
}

/// A choice and the prompt it has reached, as one row shows them.
fn choice_and_pin(page: &Value, (title, label): (&str, &str)) -> Value {
    let row = row(page, title, label);
    json!([
        row["default"],
        row["override"],
        row["effective"],
        row["pinState"]
    ])
}

const SHARED: &str = "Shared folder";
const REQUIRED: (&str, &str) = ("Fixture Skill", SHARED);
const MEETING: (&str, &str) = ("Meeting Notes", "CortexKit · Shared folder");
const SHARED_RELEASE: (&str, &str) = ("Release Notes", SHARED);
const GUIDE: (&str, &str) = ("Team Docs", "Team Docs · Plugin package");
const GUIDE_KEY: &str = "tool-plugin-local-teamdocs-v1";

fn reply_style(value: &str) -> Value {
    json!({"kind":"option", "id":"reply_style", "value":value})
}

async fn capture_changes() {
    let home = PathBuf::from(std::env::var_os("HOME").unwrap());
    let fixture = Fixture::new();
    let _catalog = use_configuration_fixture(true);
    write_world(&home, &fixture);
    let plexus = Plexus::default();
    let _plugins = plexus.serve();
    let agent = hire(&fixture, "skill-changes-identity").await;
    let agent = agent.as_str();
    let project = fixture.root.join("project");
    sample_runner::run_saved_choices(fixture.manager(), agent)
        .await
        .unwrap();
    let mut page = Page::open(fixture.handler.clone(), agent, project.clone(), 0).await;

    let first = page.read(Some("before_changes"), None).await;
    let mut fixed = FixedIds::new(&first, 'b');
    let required_line =
        "- Fixture Skill: The persona needs it. Read knowhow(id=\"fixture-skill\") before such work.";
    assert_eq!(page.prompt(), [required_line]);
    assert_eq!(
        choice_and_pin(&first, REQUIRED),
        json!(["pinned", null, "pinned", "present"])
    );

    // The watch checks again after a plugin event, and says nothing when the
    // list it would show is the same.
    let lists = plexus.lists.get();
    page.plugin_skills_changed().await;
    page.quiet().await;
    assert_eq!(plexus.lists.get(), lists + 1);
    page.record_watch("watch_unchanged", json!({"changed": null}));

    // A new folder changes only the list. Nobody saved anything.
    write_skill(&home, "trip-planner", "Trip Planner", "Plan a short trip.");
    let added = page.read(Some("after_new_skill"), Some(0)).await;
    let hint = page.changed(0);
    page.record_watch("watch_new_skill", json!({"changed": hint}));
    assert_ne!(
        added["result"]["skillInventory"]["revision"],
        first["result"]["skillInventory"]["revision"]
    );
    assert_eq!(
        choice_and_pin(&added, ("Trip Planner", SHARED)),
        json!(["search", null, "search", "absent"])
    );

    // One save of every kind of choice. The app never sees the reply, and asks
    // again with the same key.
    let mixed = batch(
        &added,
        agent,
        "save-mixed",
        json!([
            pick(&added, MEETING, "pinned"),
            pick(&added, GUIDE, "pinned"),
            reply_style("end_of_turn"),
            {"kind":"flow", "id":"phone-template", "checked":true},
        ]),
    );
    let saved = page.save(Some("save_mixed"), true, &mixed, Some(1)).await;
    let again = page.save(None, true, &mixed, None).await;
    assert_eq!(again, saved);
    let mut reused = mixed.clone();
    reused["changes"][0]["delivery"] = json!("off");
    let before = page.stored();
    let reply = page
        .save(Some("save_with_used_key"), true, &reused, None)
        .await;
    assert_eq!(reply["code"], "request_key_reused");
    assert_eq!(page.stored(), before);

    // The choice is saved. The prompt the Fonso runs with hasn't changed yet.
    let waiting = page.read(Some("waiting_for_prompt"), None).await;
    for skill in [MEETING, GUIDE] {
        assert_eq!(
            choice_and_pin(&waiting, skill),
            json!(["search", "pinned", "pinned", "pending_add"])
        );
    }
    assert_eq!(page.prompt(), [required_line]);
    assert!(flow(&waiting, "phone-template")["checked"]
        .as_bool()
        .unwrap());

    page.run_saved_choices().await;
    page.hint("watch_prompt_applied", 1).await;
    page.quiet().await;
    let running = page.read(Some("prompt_applied"), None).await;
    for skill in [MEETING, GUIDE] {
        assert_eq!(
            choice_and_pin(&running, skill),
            json!(["search", "pinned", "pinned", "present"])
        );
    }
    assert_eq!(
        running["result"]["skillInventory"]["revision"],
        waiting["result"]["skillInventory"]["revision"],
        "a new prompt must not make an open page's edits stale"
    );
    let meeting_line =
        "- Meeting Notes: Write short notes. Read knowhow(id=\"meeting-notes\") before such work.";
    let guide_line = format!("- Team Docs: read knowhow(id=\"{GUIDE_KEY}\") before using it, then call its tools from a codemode program.");
    assert_eq!(
        page.prompt(),
        [required_line, meeting_line, guide_line.as_str()]
    );

    // Every name of one skill opens the same text.
    let meeting = row(&running, MEETING.0, MEETING.1)["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let shared_release = row(&running, SHARED_RELEASE.0, SHARED_RELEASE.1)["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let text = page.opens(Some("lookup_by_name"), "meeting-notes").await;
    assert_eq!(page.opens(Some("lookup_by_id"), &meeting).await, text);
    assert_eq!(
        page.opens(Some("lookup_by_reference"), MEETING_NOTES).await,
        text
    );
    page.opens(Some("lookup_plugin_guide"), GUIDE_KEY).await;
    // A name two skills share opens the project's, and the id opens its own.
    let project_copy = page.opens(None, "release-notes").await;
    assert!(project_copy.contains("(project)"), "{project_copy}");
    let shared_copy = page
        .opens(Some("lookup_second_copy"), &shared_release)
        .await;
    assert!(shared_copy.contains("(shared)"), "{shared_copy}");
    let found = |reply: &Value| {
        reply["structuredContent"]["ids"]
            .as_array()
            .unwrap()
            .clone()
    };
    let query = json!({"query": "write short meeting notes"});
    let reply = page.knowhow(None, query.clone()).await;
    assert_eq!(found(&reply)[0], "meeting-notes", "{reply}");

    // Turned off, it is gone at once. The running prompt still names it until
    // the next one is applied.
    let off = batch(
        &running,
        agent,
        "save-off",
        json!([pick(&running, MEETING, "off")]),
    );
    page.save(Some("save_turned_off"), false, &off, Some(2))
        .await;
    let removing = page.read(Some("waiting_for_removal"), None).await;
    assert_eq!(
        choice_and_pin(&removing, MEETING),
        json!(["search", "off", "off", "pending_remove"])
    );
    assert!(page.prompt().contains(&meeting_line.to_owned()));
    page.refuses(
        Some("lookup_turned_off"),
        "meeting-notes",
        "skill_not_available",
    )
    .await;
    for id in [meeting.as_str(), MEETING_NOTES] {
        page.refuses(None, id, "skill_not_available").await;
    }
    let reply = page.knowhow(None, query).await;
    assert!(
        !reply.to_string().contains("meeting-notes")
            && !reply.to_string().contains(meeting.as_str()),
        "{reply}"
    );

    // Restart: a new process opens the same store.
    page.module.shutdown().await;
    let (samples, cases) = (page.samples, page.cases);
    let (handler, root) = crate::bind_identity_tests::initialized_handler_with_store(
        |descriptor| {
            let StorageBackend::Sqlite { path, .. } = &descriptor.backend else {
                panic!("expected a SQLite fixture");
            };
            let conn = rusqlite::Connection::open_with_flags(
                fixture.root.join("store.sqlite"),
                rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
            )
            .unwrap();
            conn.execute("VACUUM INTO ?1", [path]).unwrap();
            prefrontal_core_store::open_cut_migrated_for_tests(descriptor)
        },
        |manager| manager.persona = fixture.manager.persona.clone(),
    );
    apply_install_read(&handler.state().unwrap().store, "42.0.0");
    let mut page = Page::open(handler, agent, project, 2).await;
    (page.samples, page.cases) = (samples, cases);
    let reopened = page.read(None, None).await;
    assert_eq!(reopened, removing);
    assert!(page.prompt().contains(&meeting_line.to_owned()));
    page.refuses(None, "meeting-notes", "skill_not_available")
        .await;
    // The first save again, long after its lost reply. It gets the answer it
    // missed, and the newer choice stays.
    let before = page.stored();
    let late = page
        .save(Some("save_mixed_replayed_later"), true, &mixed, None)
        .await;
    assert_eq!(late, saved);
    assert_eq!(page.stored(), before);

    page.run_saved_choices().await;
    page.hint("watch_removal_applied", 2).await;
    let removed = page.read(None, None).await;
    assert_eq!(
        choice_and_pin(&removed, MEETING),
        json!(["search", "off", "off", "absent"])
    );
    assert_eq!(page.prompt(), [required_line, guide_line.as_str()]);

    // An option alone needs no list revision and leaves every skill as it was.
    let option = patch(
        agent,
        2,
        "save-option",
        json!([reply_style("while_working")]),
    );
    page.save(Some("save_option_only"), false, &option, Some(3))
        .await;
    let current = page.read(None, None).await;
    assert_eq!(
        current["result"]["skillInventory"],
        removed["result"]["skillInventory"]
    );

    let locked = batch(
        &current,
        agent,
        "save-required-off",
        json!([
            pick(&current, REQUIRED, "off"),
            reply_style("end_of_turn"),
            {"kind":"flow", "id":"phone-template", "checked":false},
        ]),
    );
    page.refuse(
        Some("save_required_skill"),
        true,
        &locked,
        "delivery_not_allowed",
    )
    .await;

    // The plugin's skills change after the save arrives and before its skills
    // are checked. Then the option and the flow aren't saved either.
    let changes = |page: &Value| {
        json!([
            pick(page, MEETING, "default"),
            reply_style("end_of_turn"),
            {"kind":"flow", "id":"phone-template", "checked":false},
        ])
    };
    let raced = batch(&current, agent, "save-raced", changes(&current));
    plexus.changes_to.set(Some("all, edited"));
    page.refuse(
        Some("save_after_source_changed"),
        false,
        &raced,
        "skill_inventory_stale",
    )
    .await;
    assert!(plexus.changes_to.take().is_none());
    page.plugin_skills_changed().await;
    page.hint("watch_plugin_changed", 3).await;
    // The page looks the same, but its revision is new.
    let fresh = page.read(Some("plugin_changed"), None).await;
    assert_eq!(
        fresh["result"]["skillInventory"]["items"],
        current["result"]["skillInventory"]["items"]
    );
    page.refuse(None, true, &raced, "skill_inventory_stale")
        .await;
    let retried = batch(&fresh, agent, "save-retried", changes(&fresh));
    page.save(Some("save_read_again"), false, &retried, Some(4))
        .await;
    let reset = page.read(Some("after_reset"), None).await;
    assert_eq!(
        choice_and_pin(&reset, MEETING),
        json!(["search", null, "search", "absent"])
    );
    assert_eq!(flow(&reset, "phone-template")["checked"], false);
    assert_eq!(reset["result"]["options"][0]["value"], "end_of_turn");
    page.opens(None, "meeting-notes").await;

    // Service Connections can't read the plugin's package any more. Its skills
    // are gone from the list, and every other skill can still be saved.
    plexus.unread.set(Some(PLUGIN));
    page.plugin_skills_changed().await;
    page.hint("watch_source_unavailable", 4).await;
    let partial = page.read(Some("source_unavailable"), None).await;
    let unavailable = &partial["result"]["skillInventory"]["unavailableSources"];
    assert_eq!(unavailable[0]["reasonCode"], "source_unavailable");
    let guide = batch(
        &reset,
        agent,
        "save-unavailable",
        json!([pick(&reset, GUIDE, "off"), reply_style("while_working")]),
    );
    page.refuse(
        Some("save_unavailable_skill"),
        true,
        &guide,
        "skill_source_unavailable",
    )
    .await;
    page.refuses(
        Some("lookup_unavailable"),
        GUIDE_KEY,
        "skill_source_unavailable",
    )
    .await;
    let unaffected = batch(
        &partial,
        agent,
        "save-partial",
        json!([pick(&partial, SHARED_RELEASE, "off")]),
    );
    page.save(Some("save_while_partial"), true, &unaffected, Some(5))
        .await;
    // The guide's saved choice waits for its plugin to come back.
    plexus.unread.set(None);
    page.plugin_skills_changed().await;
    page.hint("watch_source_back", 5).await;
    let back = page.read(None, None).await;
    assert_eq!(
        choice_and_pin(&back, GUIDE),
        json!(["search", "pinned", "pinned", "present"])
    );
    assert_eq!(
        row(&back, SHARED_RELEASE.0, SHARED_RELEASE.1)["override"],
        "off"
    );
    page.module.shutdown().await;

    let (cases, mut samples) = (page.cases, page.samples);
    for name in &cases {
        fixed.apply(samples.get_mut(name).unwrap());
    }
    for (folder, shown) in [(&home, "/home/example"), (&fixture.root, "/work/example")] {
        let real = fs::canonicalize(folder).unwrap();
        for sample in samples.values_mut() {
            edit_strings(sample, &mut |text| {
                for folder in [real.as_path(), folder.as_path()] {
                    *text = text.replace(folder.to_str().unwrap(), shown);
                }
            });
        }
    }
    assert!(!json!(samples)
        .to_string()
        .contains(prefrontal_test_support::scratch_root().to_str().unwrap()));
    fs::remove_dir_all(root).unwrap();
    check_file(
        CHANGES_UPDATE,
        "skill-changes.json",
        "SKILL-CHANGES.SHA256SUMS",
        &samples,
    );
    if std::env::var_os(CHANGES_UPDATE).is_none() {
        assert_eq!(manifest_file("skill-changes.json")["cases"], json!(cases));
    }
}

/// A persona that recommends two GitHub skills already in the shared folder
/// must show each one once, whichever of its names is used.
#[test]
fn recommended_github_skills_are_one_row_each_under_every_name() {
    in_own_home(
        module_path!(),
        "recommended_github_skills_are_one_row_each_under_every_name",
        CHANGES_UPDATE,
        check_recommended_skills,
    );
}

async fn check_recommended_skills() {
    use prefrontal_core_module::persona_selection_test_support::{package_pin, publish_catalog};

    let home = PathBuf::from(std::env::var_os("HOME").unwrap());
    let fixture = Fixture::new();
    let _catalog = use_configuration_fixture(true);
    let _plugins = use_plugin_fixture(|_| Err("Service Connections is down".into()));
    let skills = [
        ("spec-campaigns", "Spec campaigns"),
        ("work-tool", "Work tool"),
    ];
    let reference = |name: &str| format!("github:cortexkit/skills#{name}");
    let installed = skills.map(|(name, title)| {
        let folder = write_skill(&home, name, title, "Follow the shared steps.");
        (
            reference(name),
            name,
            mark_as_github_install(&folder, &reference(name)),
        )
    });
    // The Fonso's persona is updated to one that recommends both skills.
    let agent = hire(&fixture, "recommended-skills").await;
    let agent = agent.as_str();
    let persona = package_pin(
        &fixture.root,
        json!({
            "schema":"ck-package/v1", "name":DEFAULT_HEAD_PERSONA, "title":"Software engineering",
            "version":"1.2.3", "kind":"persona", "summary":"Recommends two skills.",
            "license":"MIT", "source":"https://example.test/personas",
            "requires":{"capabilities":[],"packages":{}},
            "body":{"prompt":"prompt.jinja", "capabilities":[], "flows":[],
                "skills": installed.clone().map(|(reference, _, content)| json!({
                    "skill":reference, "commit":COMMIT, "content_sha256":content,
                    "need":"recommended", "delivery":"search"}))},
        }),
        None,
        "Persona text.",
        true,
    );
    let mut pins = vec![persona];
    pins.extend(installed.map(|(reference, skill, content)| {
        json!({"name":reference, "version":COMMIT, "kind":"skill", "source":"github",
            "repository":"cortexkit/skills", "skill":skill, "content_sha256":content,
            "incarnation":"43".repeat(16), "root":true})
    }));
    publish_catalog(fixture.manager(), &fixture.root, &pins).await;
    let installed = fixture.manager().installed_packages();
    assert_eq!(
        installed.persona_pin(DEFAULT_HEAD_PERSONA).unwrap().version,
        "1.2.3"
    );
    apply_install_read(fixture.store(), "1.2.3");
    sample_runner::run_saved_choices(fixture.manager(), agent)
        .await
        .unwrap();
    let project = fixture.root.join("project");
    let mut page = Page::open(fixture.handler.clone(), agent, project, 0).await;

    let source = "CortexKit · Shared folder";
    let first = page.read(None, None).await;
    let rows = first["result"]["skillInventory"]["items"]
        .as_array()
        .unwrap();
    assert_eq!(rows.len(), 2, "{first}");
    for list in ["/skills", "/other/skills"] {
        let rows = first["result"].pointer(list).unwrap().as_array().unwrap();
        assert_eq!(rows.len(), if list == "/skills" { 2 } else { 0 }, "{first}");
    }
    for (name, title) in skills {
        let skill = row(&first, title, source);
        assert_eq!(skill["personaNeed"], "recommended");
        assert_eq!(skill["source"]["reference"], reference(name));
        assert_eq!(
            choice_and_pin(&first, (title, source)),
            json!(["search", null, "search", "absent"])
        );
    }
    assert!(page.prompt().is_empty());

    let (name, title) = skills[0];
    let names = |page: &Value| {
        let id = row(page, title, source)["id"].as_str().unwrap().to_owned();
        [name.to_owned(), reference(name), id]
    };
    let text = page.opens(None, name).await;
    for id in names(&first) {
        assert_eq!(page.opens(None, &id).await, text, "{id}");
    }
    let mut current = first;
    for (revision, delivery) in (1..).zip(["pinned", "off", "default"]) {
        let save = batch(
            &current,
            agent,
            &format!("save-{delivery}"),
            json!([pick(&current, (title, source), delivery)]),
        );
        page.save(None, true, &save, Some(revision)).await;
        let before = page.prompt();
        page.run_saved_choices().await;
        let line = format!(
            "- {title}: Follow the shared steps. Read knowhow(id=\"{name}\") before such work."
        );
        assert_eq!(
            page.prompt(),
            if delivery == "pinned" {
                vec![line]
            } else {
                vec![]
            }
        );
        if page.prompt() != before {
            assert_eq!(
                app_reads::watch_frame(&mut page.module, page.phone, page.watch).await,
                page.changed(revision)
            );
        }
        current = page.read(None, None).await;
        assert_eq!(
            current["result"]["skillInventory"]["items"]
                .as_array()
                .unwrap()
                .len(),
            2
        );
        for id in names(&current) {
            if delivery == "off" {
                page.refuses(None, &id, "skill_not_available").await;
            } else {
                assert_eq!(page.opens(None, &id).await, text, "{id}");
            }
        }
    }
    page.module.shutdown().await;
}

fn manifest_file(name: &str) -> Value {
    let manifest = fs::read(recorded().join("manifest.json")).unwrap();
    let manifest: Value = serde_json::from_slice(&manifest).unwrap();
    manifest["files"]
        .as_array()
        .unwrap()
        .iter()
        .find(|file| file["name"] == name)
        .unwrap_or_else(|| panic!("manifest.json doesn't list {name}"))
        .clone()
}

#[test]
fn skill_sample_manifest_lists_every_file_and_case() {
    let names = fs::read_dir(recorded())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name.ends_with(".json") && name != "manifest.json")
        .collect::<Vec<_>>();
    assert_eq!(names.len(), 3, "{names:?}");
    for name in names {
        let listed = manifest_file(&name);
        let bytes = fs::read(recorded().join(&name)).unwrap();
        let samples: BTreeMap<String, Value> = serde_json::from_slice(&bytes).unwrap();
        let mut cases: Vec<String> = serde_json::from_value(listed["cases"].clone()).unwrap();
        cases.sort();
        assert_eq!(cases, samples.into_keys().collect::<Vec<_>>(), "{name}");
        let sums = fs::read_to_string(recorded().join(listed["sums"].as_str().unwrap())).unwrap();
        assert_eq!(sums, format!("{:x}  {name}\n", Sha256::digest(bytes)));
    }
}

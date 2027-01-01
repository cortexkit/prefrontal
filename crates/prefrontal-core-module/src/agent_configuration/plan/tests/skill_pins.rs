use std::cell::{Cell, RefCell};
use std::path::PathBuf;
use std::rc::Rc;

use prefrontal_base::fetch_plan::plan::{build_plan, FetchPlan};
use prefrontal_base::flow_relay::HeadScope;
use prefrontal_base::persona::manifest::{PersonaSkill, SkillDelivery};
use prefrontal_base::skill_inventory::{
    Delivery, FileScope, FileSkill, GithubReference, Inventory as Skills, MarkerVerdict,
    SkillMetadata,
};
use prefrontal_core_store::runner_head::RunnerHeadBinding;
use prefrontal_test_support::ScratchDir;

use super::*;
use crate::agent_configuration::plan::skill_pins::PlanSkillPins;
use crate::agent_configuration::skills::{choices, resolve_local, view, LocalSources};
use crate::agent_configuration::test_support::{
    installed_skill_fixture, use_configuration_fixture, use_plugin_fixture,
    use_skill_package_fixture,
};
use crate::agent_configuration::{ChangeRequest, ReadRequest};

const PACKAGE: &str = "@example/release-tools";

fn policy(id: &str, need: PersonaNeed, default_delivery: SkillDelivery) -> PersonaSkill {
    PersonaSkill {
        skill: id.into(),
        need,
        default_delivery,
    }
}

fn file(scope: FileScope, name: &str, title: &str, marker: MarkerVerdict) -> FileSkill {
    FileSkill {
        scope,
        relative_folder: name.into(),
        metadata: SkillMetadata {
            readable_title: Some(title.into()),
            description: "A sample skill".into(),
        },
        marker,
    }
}

fn shared(name: &str, title: &str) -> FileSkill {
    let root = "/home/example/.agents/skills".into();
    file(
        FileScope::Shared { root },
        name,
        title,
        MarkerVerdict::Unmarked,
    )
}

fn resolve(
    files: &[FileSkill],
    packages: Vec<prefrontal_base::skill_inventory::PackagePin>,
    lists: &PersonaLists,
    stored: &[AgentConfigurationItem],
) -> Skills {
    let local = LocalSources {
        files: files.to_vec(),
        ..Default::default()
    };
    resolve_local(None, local, packages, lists, stored)
}

fn prompt(pins: &BTreeMap<String, String>) -> String {
    let mut selection = HeadSelection::default();
    selection.pinned_skills = pins.clone();
    let mut text = String::new();
    selection.append_pins(&mut text);
    text
}

fn saved(row: &str, delivery: Delivery) -> AgentConfigurationItem {
    choices::item(ConfigurationItemKind::Skill, row.into(), delivery)
}

#[test]
fn only_the_winning_copy_of_a_required_name_is_pinned() {
    let mut lists = PersonaLists {
        skills: vec![policy(
            "notes",
            PersonaNeed::Mandatory,
            SkillDelivery::Pinned,
        )],
        ..Default::default()
    };
    lists.explicit_skills.insert("notes".into());
    let project = file(
        FileScope::Project {
            checkout: "/project".into(),
        },
        "notes",
        "Project notes",
        MarkerVerdict::Unmarked,
    );
    let files = [project, shared("notes", "Shared notes")];
    let before = resolve(&files, vec![], &lists, &[]);
    let copy = before
        .rows()
        .find(|row| row.view.title == "Shared notes")
        .unwrap();
    assert!(!copy.mandatory());
    let off = saved(copy.view.id.as_str(), Delivery::Off);
    let skills = resolve(&files, vec![], &lists, &[off]);
    let copy = skills.row(copy.view.id.as_str()).unwrap();
    assert_eq!(copy.view.effective, Some(Delivery::Off));
    let pins = PlanSkillPins::default()
        .local(&skills, &BTreeMap::new())
        .unwrap();
    assert_eq!(
        prompt(&pins),
        "\n- Project notes: A sample skill. Read knowhow(id=\"notes\") before such work.\n"
    );
}

#[test]
fn a_pin_the_persona_delivers_adds_no_line_and_never_waits() {
    let mut lists = PersonaLists {
        skills: vec![
            policy("notes", PersonaNeed::Mandatory, SkillDelivery::Pinned),
            policy(PACKAGE, PersonaNeed::Mandatory, SkillDelivery::Pinned),
        ],
        ..Default::default()
    };
    let files = [shared("notes", "Notes")];
    let packages = || vec![installed_skill_fixture(PACKAGE, "Release tools")];
    let plan = PlanSkillPins::default();
    // A captured signature lists every pinned package, delivered or not.
    let wanted = || Signature {
        pins: BTreeMap::from([(PACKAGE.into(), "Release tools".into())]),
        ..Default::default()
    };
    let current = Signature::default();
    let state = |skills: &Skills, selection: Option<&HeadSelection>| {
        let page = view::inventory(skills, selection, true, true);
        let rows = page["items"].as_array().unwrap();
        rows.iter()
            .map(|row| row["pinState"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>()
    };

    let inherited = resolve(&files, packages(), &lists, &[]);
    assert!(plan.local(&inherited, &wanted().pins).unwrap().is_empty());
    let compared = plan
        .comparable(wanted(), &current, &inherited, Some(&Default::default()))
        .unwrap();
    assert_eq!(compared, current);
    assert_eq!(state(&inherited, None), ["present", "present"]);

    lists
        .explicit_skills
        .extend(["notes".to_owned(), PACKAGE.to_owned()]);
    let explicit = resolve(&files, packages(), &lists, &[]);
    let pins = plan.local(&explicit, &wanted().pins).unwrap();
    let text = prompt(&pins);
    assert!(text.contains("Notes: A sample skill. Read knowhow(id=\"notes\")"));
    assert!(text.contains(&format!("Release tools: read knowhow(id=\"{PACKAGE}\")")));
    let compared = plan
        .comparable(wanted(), &current, &explicit, Some(&Default::default()))
        .unwrap();
    assert_ne!(compared, current);
    assert_eq!(state(&explicit, None), ["pending_add", "pending_add"]);
    let mut selection = HeadSelection::default();
    selection.pinned_skills = pins;
    assert_eq!(state(&explicit, Some(&selection)), ["present", "present"]);
}

#[test]
fn two_persona_names_for_one_skill_make_one_pin_in_either_order() {
    let reference = "github:example/skills#notes";
    let files = [file(
        FileScope::Shared {
            root: "/home/example/.agents/skills".into(),
        },
        "notes",
        "Notes",
        MarkerVerdict::Verified {
            reference: GithubReference::new(reference).unwrap(),
            commit: "1".repeat(40),
            content_sha256: "2".repeat(64),
            display: Default::default(),
        },
    )];
    let mut entries = [
        policy(reference, PersonaNeed::Recommended, SkillDelivery::Pinned),
        policy("notes", PersonaNeed::Recommended, SkillDelivery::Search),
    ];
    for _ in 0..2 {
        let mut lists = PersonaLists {
            skills: entries.to_vec(),
            ..Default::default()
        };
        lists.explicit_skills.insert(reference.into());
        let skills = resolve(&files, vec![], &lists, &[]);
        assert_eq!(skills.rows().count(), 1);
        let pins = PlanSkillPins::default()
            .local(&skills, &BTreeMap::new())
            .unwrap();
        assert_eq!(
            pins,
            BTreeMap::from([("notes".into(), "Notes\nA sample skill.".into())])
        );
        entries.reverse();
    }
}

pub(super) fn sandbox_home(path: &Path) -> impl Drop {
    struct Restore(Option<std::ffi::OsString>);
    impl Drop for Restore {
        fn drop(&mut self) {
            match self.0.take() {
                Some(home) => std::env::set_var("HOME", home),
                None => std::env::remove_var("HOME"),
            }
        }
    }
    let restore = Restore(std::env::var_os("HOME"));
    std::env::set_var("HOME", path);
    restore
}

struct Head {
    runtime: Arc<ManagerRuntime>,
    agent: String,
    root: PathBuf,
    home: ScratchDir,
}

impl Head {
    fn new() -> Self {
        let runtime = crate::manager_runtime::tests::runtime();
        runtime
            .store
            .reconcile_catalog_selections(Default::default(), 0)
            .unwrap();
        let agent = crate::runner_head_runtime::persona_option_test_head(&runtime);
        let root = runtime.data_dir().unwrap().to_path_buf();
        Self {
            runtime,
            agent,
            root,
            home: ScratchDir::new("skill-pins-home"),
        }
    }

    fn write_skill(&self, folder: &Path, name: &str, title: &str) -> PathBuf {
        let path = folder.join(".agents/skills").join(name);
        std::fs::create_dir_all(&path).unwrap();
        std::fs::write(
            path.join("SKILL.md"),
            format!("---\nname: {name}\ntitle: {title}\ndescription: A sample skill\n---\n"),
        )
        .unwrap();
        path
    }

    async fn row(&self, title: &str) -> String {
        self.rows().await[title].clone()
    }

    async fn rows(&self) -> BTreeMap<String, String> {
        self.read().await["skillInventory"]["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| {
                (
                    row["title"].as_str().unwrap().into(),
                    row["id"].as_str().unwrap().into(),
                )
            })
            .collect()
    }

    async fn read(&self) -> Value {
        self.runtime
            .read_agent_configuration(ReadRequest {
                agent_id: self.agent.clone(),
            })
            .await
            .unwrap()
    }

    /// Save one choice the way the Skills page does.
    async fn choose(&self, title: &str, delivery: &str) {
        let page = self.read().await;
        let row = self.row(title).await;
        let request: ChangeRequest = serde_json::from_value(json!({
            "agentId": self.agent, "expectedRevision": page["revision"],
            "requestKey": format!("choose-{}", page["revision"]),
            "skillInventoryRevision": page["skillInventory"]["revision"],
            "changes": [{"kind":"skill","id":row,"delivery":delivery}],
        }))
        .unwrap();
        self.runtime.configure_agent(request).await.unwrap();
    }

    async fn compose(&self) -> Result<(FetchPlan, HeadPlanInput), ErrorBody> {
        let mut input = self
            .runtime
            .capture_head_plan_input(&self.agent, &self.root)?
            .unwrap();
        let (mut spec, _) = default_head_spec();
        // The fixture persona requires `board/v1`.
        let board = json!({"tools":[{"name":"fixture_board","capabilities":["board/v1"]}]});
        spec.tool_items.push(ToolItem {
            item: PlanItem::new("fixture-board", "head", json!({})),
            tools: manifest_from_answer("fixture-board", &board).unwrap().tools,
        });
        let modules = ["aft", "basal", "fixture-board"].map(
            |module| json!({"module_id":module,"capabilities":{"provides":["tool-provider/v1"]}}),
        );
        let port = ProviderPort {
            fixture_catalogs: BTreeMap::from([("fixture-board".into(), board)]),
            ..Default::default()
        };
        let preflighter = Preflighter::new(Arc::new(ManifestCache::new()), port, "test");
        self.runtime
            .configure_head_plan_from(&input, &mut spec, &preflighter, &modules, &self.root)
            .await?;
        let scope = HeadScope {
            agent_id: self.agent.clone(),
            session_id: "ses_options".into(),
            harness: "opencode2".into(),
            scope_ref: "head-scope".into(),
            scope_epoch: 1,
            attributes: Default::default(),
        };
        self.runtime
            .configure_plugin_pins(&self.agent, &mut input, &mut spec, &scope, &self.root)
            .await?;
        Ok((build_plan(&spec).unwrap(), input))
    }

    fn accept(&self, plan: &FetchPlan, guard: &Guard) {
        self.runtime
            .store
            .record_rechecked_runner_head_plan_mode(
                &RunnerHeadBinding {
                    agent_id: self.agent.clone(),
                    runner_module: "thalamus-harness".into(),
                    harness: "opencode2".into(),
                    native_session: "ses_options".into(),
                    project_root: self.root.to_string_lossy().into_owned(),
                    model: json!({"provider":"anthropic","model":"claude-opus-4-7"}),
                    plan: plan.value.clone(),
                    plan_identity: plan.identity.clone(),
                    host_started_at_ms: Some(1),
                    adopted_at_ms: Some(1),
                },
                false,
                4,
                Some(guard),
                None,
            )
            .unwrap();
    }

    async fn apply(&self) -> BTreeMap<String, String> {
        let (plan, input) = self.compose().await.unwrap();
        self.accept(&plan, &input.guard);
        assert!(!self.pending());
        skills_of(&plan)
    }

    fn pending(&self) -> bool {
        self.runtime
            .store
            .catalog_plan_is_pending(&self.agent)
            .unwrap()
    }

    /// Whether the plan waits for changes, after comparing it again.
    async fn compare(&self) -> bool {
        let binding = self
            .runtime
            .store
            .runner_head_binding(&self.agent)
            .unwrap()
            .unwrap();
        self.runtime
            .mark_changed_catalog_plan(&binding)
            .await
            .unwrap();
        self.pending()
    }

    fn signature(&self) -> Signature {
        self.runtime
            .store
            .applied_catalog_plan(&self.agent)
            .unwrap()
            .unwrap()
    }
}

fn selection_of(plan: &FetchPlan) -> HeadSelection {
    HeadSelection::from_plan(&plan.value)
        .unwrap()
        .unwrap_or_default()
}

fn skills_of(plan: &FetchPlan) -> BTreeMap<String, String> {
    selection_of(plan).pinned_skills
}

#[tokio::test]
async fn a_file_pin_marks_the_plan_and_changes_no_tools() {
    let _lock = prefrontal_base::knowhow::TEST_ENV_LOCK.lock().unwrap();
    let _persona = use_configuration_fixture(true);
    // Every plugin call fails. A file pin must not wait for Service Connections.
    let _plexus = use_plugin_fixture(|_| Err("not running".into()));
    let head = Head::new();
    let _home = sandbox_home(head.home.path());
    head.write_skill(&head.root, "first-notes", "First notes");
    head.write_skill(&head.root, "more-notes", "More notes");

    let (before, input) = head.compose().await.unwrap();
    head.accept(&before, &input.guard);
    head.choose("First notes", "pinned").await;
    assert!(head.pending());
    let (after, input) = head.compose().await.unwrap();
    for part in ["tool_items", "composition"] {
        assert_eq!(after.value[part], before.value[part], "{part}");
    }
    assert_eq!(
        serde_json::to_value(&after.tool_definitions).unwrap(),
        serde_json::to_value(&before.tool_definitions).unwrap()
    );
    let mut expected = HeadSelection::default();
    expected.runner_providers_only = true;
    expected
        .pinned_skills
        .insert("first-notes".into(), "First notes\nA sample skill.".into());
    assert_eq!(selection_of(&after), expected);
    assert_eq!(
        prompt(&skills_of(&after)),
        "\n- First notes: A sample skill. Read knowhow(id=\"first-notes\") before such work.\n"
    );
    // The stored signature still lists only packages.
    assert!(input.guard.signature.pins.is_empty());
    head.accept(&after, &input.guard);
    assert!(!head.compare().await);

    head.choose("More notes", "pinned").await;
    assert!(head.pending());
    head.apply().await;
    head.choose("First notes", "search").await;
    assert!(head.pending());
    assert_eq!(
        head.apply().await.keys().collect::<Vec<_>>(),
        ["more-notes"]
    );
    assert!(!head.compare().await);
}

#[test]
fn a_skill_choice_keeps_a_chosen_persona_and_starts_no_configuration() {
    let row = |persona: &str, items| AgentConfiguration {
        persona_id: persona.into(),
        persona_incarnation: None,
        autonomy_level: None,
        autonomy_only: false,
        revision: 1,
        updated_at_ms: 0,
        updated_by: ConfigurationActor::Person,
        tools_chosen: None,
        items,
    };
    let default = head_persona_package(None);
    let pin = || vec![saved("skill/v1/example", Delivery::Pinned)];
    let saves = |row: &AgentConfiguration| {
        person_saved_configuration(&row.persona_id, None, Some(row), &Default::default())
    };
    assert!(!saves(&row(default, pin())));
    assert!(saves(&row(default, vec![])));
    assert!(saves(&row("@example/persona", vec![])));
    assert!(saves(&row("@example/persona", pin())));
}

#[tokio::test]
async fn a_shadowing_copy_moves_the_pin_to_a_key_that_opens_the_same_skill() {
    let _lock = prefrontal_base::knowhow::TEST_ENV_LOCK.lock().unwrap();
    let _persona = use_configuration_fixture(true);
    let _plexus = use_plugin_fixture(|_| Err("not running".into()));
    let _packages =
        use_skill_package_fixture(vec![installed_skill_fixture(PACKAGE, "Release tools")]);
    let head = Head::new();
    let _home = sandbox_home(head.home.path());
    head.write_skill(head.home.path(), "notes", "Shared notes");
    head.choose("Shared notes", "pinned").await;
    assert_eq!(
        head.apply().await,
        BTreeMap::from([("notes".into(), "Shared notes\nA sample skill.".into())])
    );
    let shared = head.row("Shared notes").await;

    // Without another change, a shadow that comes and goes leaves nothing.
    let shadow = head.write_skill(&head.root, "notes", "Project notes");
    assert!(head.compare().await);
    std::fs::remove_dir_all(&shadow).unwrap();
    assert!(!head.compare().await);

    // An unrelated package pin waits too, and stays when the shadow is gone.
    head.choose("Release tools", "pinned").await;
    assert!(head.pending());
    let shadow = head.write_skill(&head.root, "notes", "Project notes");
    assert!(head.compare().await);
    let staged = skills_of(&head.compose().await.unwrap().0);
    assert_eq!(
        staged.keys().map(String::as_str).collect::<Vec<_>>(),
        [PACKAGE, &shared]
    );
    assert_eq!(staged[&shared], "Shared notes\nA sample skill.");
    std::fs::remove_dir_all(&shadow).unwrap();
    assert!(head.compare().await);
    let staged = skills_of(&head.compose().await.unwrap().0);
    assert_eq!(staged.keys().collect::<Vec<_>>(), [PACKAGE, "notes"]);

    // Once the row ID is in the running prompt, it stays there.
    let shadow = head.write_skill(&head.root, "notes", "Project notes");
    let applied = head.apply().await;
    assert_eq!(
        applied.keys().map(String::as_str).collect::<Vec<_>>(),
        [PACKAGE, &shared]
    );
    std::fs::remove_dir_all(&shadow).unwrap();
    assert!(!head.compare().await);
    assert_eq!(skills_of(&head.compose().await.unwrap().0), applied);
}

#[tokio::test]
async fn saving_a_package_pin_under_its_row_id_keeps_the_applied_key() {
    let _lock = prefrontal_base::knowhow::TEST_ENV_LOCK.lock().unwrap();
    let _persona = use_configuration_fixture(true);
    let _plexus = use_plugin_fixture(|_| Err("not running".into()));
    let _packages =
        use_skill_package_fixture(vec![installed_skill_fixture(PACKAGE, "Release tools")]);
    let head = Head::new();
    let _home = sandbox_home(head.home.path());
    head.write_skill(&head.root, "notes", "Notes");
    head.runtime
        .store
        .apply_agent_configuration(
            prefrontal_core_store::agent_configuration::ApplyAgentConfiguration {
                agent_id: &head.agent,
                persona_id: head_persona_package(None),
                persona_incarnation: None,
                expected_revision: 0,
                updated_at_ms: 1,
                updated_by: ConfigurationActor::Person,
                request_key: "older-pin",
                changes: &[
                    prefrontal_core_store::agent_configuration::ConfigurationItemChange::Set(
                        saved(PACKAGE, Delivery::Pinned),
                    ),
                ],
            },
        )
        .unwrap();
    let input = head
        .runtime
        .capture_head_plan_input(&head.agent, &head.root)
        .unwrap()
        .unwrap();
    let signature = input.guard.signature.clone();
    assert_eq!(signature.pins.keys().collect::<Vec<_>>(), [PACKAGE]);
    // The plan an older build applied for this choice.
    let (mut spec, _) = default_head_spec();
    add_pins(&mut spec, |selection| {
        selection.pinned_skills = signature.pins.clone();
    })
    .unwrap();
    head.accept(&build_plan(&spec).unwrap(), &input.guard);
    assert!(!head.compare().await);

    head.choose("Release tools", "pinned").await;
    let items = head
        .runtime
        .store
        .agent_configuration(&head.agent)
        .unwrap()
        .unwrap()
        .items;
    assert_eq!(items.len(), 1);
    assert!(is_row_id_key(&items[0].item_id));
    assert!(!head.pending(), "only the saved key changed");

    head.choose("Notes", "pinned").await;
    head.choose("Release tools", "search").await;
    head.choose("Release tools", "pinned").await;
    assert!(head.pending());
    let applied = head.apply().await;
    assert_eq!(applied.keys().collect::<Vec<_>>(), [PACKAGE, "notes"]);
    assert_eq!(applied[PACKAGE], signature.pins[PACKAGE]);
    assert_eq!(head.signature(), signature);
    assert!(!head.compare().await);
}

const PLUGIN: &str = "@local/plugin-teamdocs";
const TAG: &str = "plugin:local.teamdocs/v1";
const GUIDE: &str = "tool-plugin-local-teamdocs-v1";

/// A Service Connections with one plugin that has a guide and another skill.
#[derive(Clone)]
struct Plexus {
    granted: Rc<Cell<bool>>,
    listed: Rc<Cell<bool>>,
    unread: Rc<Cell<Option<&'static str>>>,
    failing: Rc<RefCell<Vec<&'static str>>>,
    changing: Rc<Cell<bool>>,
}

impl Plexus {
    fn new() -> Self {
        Self {
            granted: Rc::new(Cell::new(true)),
            listed: Rc::new(Cell::new(true)),
            unread: Default::default(),
            failing: Default::default(),
            changing: Default::default(),
        }
    }

    fn serve(&self) -> impl Drop {
        let plexus = self.clone();
        use_plugin_fixture(move |request| {
            let method = request["method"].as_str().unwrap();
            if plexus.failing.borrow().contains(&method) {
                return Err("not running".into());
            }
            let state = if plexus.granted.get() {
                "granted"
            } else {
                "none"
            };
            Ok(match method {
                "plugin_access.list" => json!({"result":{"plugins":[
                    {"package":PLUGIN,"tag":TAG,"title":"Team docs","state":state}
                ]}}),
                "plugin_access.get" => json!({"result":{"state":state}}),
                "plugin_skills.list" => {
                    if plexus.changing.get() {
                        crate::plugin_access::mark_changed(
                            request["params"]["agent_id"].as_str().unwrap(),
                        );
                    }
                    let skills = [("guide", "Team docs guide", true), ("style", "Style guide", false)]
                        .into_iter()
                        .filter(|_| plexus.granted.get() && plexus.listed.get())
                        .map(|(id, title, guide)| json!({
                            "id":id, "name":id, "title":title, "description":"Example", "guide":guide,
                            "source":{"kind":"plugin_package","package":PLUGIN,"plugin_title":"Team docs"},
                        }))
                        .collect::<Vec<_>>();
                    let unread = plexus.unread.get().map(|package| json!({
                        "kind":"plugin_package","package":package,"reason_code":"source_unavailable",
                    }));
                    json!({"result":{"revision":format!("fixture-{}", skills.len()), "skills":skills,
                        "unavailable_sources":Vec::from_iter(unread)}})
                }
                other => panic!("composing a plan must not call {other}"),
            })
        })
    }
}

#[tokio::test]
async fn plugin_pins_stay_only_while_their_own_plugin_cannot_be_read() {
    let _lock = prefrontal_base::knowhow::TEST_ENV_LOCK.lock().unwrap();
    let _persona = use_configuration_fixture(true);
    let plexus = Plexus::new();
    let _served = plexus.serve();
    let head = Head::new();
    let _home = sandbox_home(head.home.path());
    let (before, input) = head.compose().await.unwrap();
    head.accept(&before, &input.guard);
    head.choose("Team docs guide", "pinned").await;
    head.choose("Style guide", "pinned").await;
    assert!(head.pending());
    let skill = head.row("Style guide").await;

    let whole_outage = ["plugin_access.list", "plugin_skills.list"];
    plexus.failing.borrow_mut().extend(whole_outage);
    let (first, input) = head.compose().await.unwrap();
    assert_eq!(first.value, before.value, "nothing is applied to keep");
    assert!(input.guard.signature.plugin_pins.is_empty());
    plexus.failing.borrow_mut().clear();

    let (plan, input) = head.compose().await.unwrap();
    head.accept(&plan, &input.guard);
    let selection = selection_of(&plan);
    assert_eq!(
        selection.pinned_skills,
        BTreeMap::from([(skill.clone(), "Style guide\nExample.".into())])
    );
    assert_eq!(
        selection.pinned_plugins,
        BTreeMap::from([(GUIDE.into(), "Team docs guide".into())])
    );
    assert!(selection.capabilities.is_empty());
    for part in ["tool_items", "composition"] {
        assert_eq!(plan.value[part], before.value[part], "{part}");
    }
    let mut text = String::new();
    selection.append_pins(&mut text);
    assert_eq!(
        text,
        format!("\n- Style guide: Example. Read knowhow(id=\"{skill}\") before such work.\n\
                 - Team docs guide: read knowhow(id=\"{GUIDE}\") before using it, then call its tools from a codemode program.\n")
    );
    let applied = head.signature();
    assert_eq!(
        applied.plugin_pins,
        BTreeMap::from([
            (skill.clone(), PLUGIN.into()),
            (GUIDE.into(), "Team docs guide".into()),
        ])
    );
    assert!(!head.compare().await);

    let unchanged = || async {
        let (now, input) = head.compose().await.unwrap();
        assert_eq!(now.value, plan.value);
        assert_eq!(input.guard.signature, applied);
        assert!(!head.compare().await);
    };
    let gone = || async {
        let (now, input) = head.compose().await.unwrap();
        assert_eq!(selection_of(&now), HeadSelection::default());
        assert!(input.guard.signature.plugin_pins.is_empty());
        assert!(head.compare().await);
    };
    plexus.listed.set(false);
    plexus.unread.set(Some(PLUGIN));
    unchanged().await;
    plexus.unread.set(Some("@local/plugin-other"));
    gone().await;
    plexus.unread.set(None);
    plexus.listed.set(true);
    unchanged().await;

    // The listing fails, the grants can't be read, or both.
    for failing in [&whole_outage[..], &whole_outage[..1], &whole_outage[1..]] {
        *plexus.failing.borrow_mut() = failing.to_vec();
        unchanged().await;
    }
    // The grants are readable and the plugin is off, so nothing hides its skills.
    plexus.granted.set(false);
    gone().await;
    plexus.granted.set(true);
    plexus.failing.borrow_mut().clear();
    unchanged().await;

    // The person's own choice still counts while nothing can be listed.
    for (title, stays) in [("Style guide", GUIDE), ("Team docs guide", skill.as_str())] {
        head.choose(title, "search").await;
        plexus.failing.borrow_mut().extend(whole_outage);
        let (now, _) = head.compose().await.unwrap();
        let selection = selection_of(&now);
        let kept: Vec<_> = selection
            .pinned_skills
            .keys()
            .chain(selection.pinned_plugins.keys())
            .collect();
        assert_eq!(kept, [stays]);
        assert!(head.compare().await);
        plexus.failing.borrow_mut().clear();
        head.choose(title, "pinned").await;
        unchanged().await;
    }
}

/// While the plugins can't be read, a comparison finds no difference. That must
/// not end the wait of a pin that belongs to one of them.
#[tokio::test]
async fn an_unreadable_plugin_keeps_a_waiting_plan_change() {
    let _lock = prefrontal_base::knowhow::TEST_ENV_LOCK.lock().unwrap();
    let _persona = use_configuration_fixture(true);
    let plexus = Plexus::new();
    let _served = plexus.serve();
    let head = Head::new();
    let _home = sandbox_home(head.home.path());
    let (before, input) = head.compose().await.unwrap();
    head.accept(&before, &input.guard);
    head.choose("Style guide", "pinned").await;
    assert!(head.compare().await);

    plexus
        .failing
        .borrow_mut()
        .extend(["plugin_access.list", "plugin_skills.list"]);
    assert!(head.compare().await, "nobody can tell yet");
    plexus.failing.borrow_mut().clear();
    assert!(head.compare().await);
}

#[tokio::test]
async fn a_plan_whose_plugins_changed_meanwhile_is_composed_again() {
    let _lock = prefrontal_base::knowhow::TEST_ENV_LOCK.lock().unwrap();
    let _persona = use_configuration_fixture(true);
    let plexus = Plexus::new();
    let _served = plexus.serve();
    let head = Head::new();
    let _home = sandbox_home(head.home.path());
    let requests = || head.runtime.take_runner_head_recompose_requests_for_test();
    head.choose("Style guide", "pinned").await;
    requests();

    plexus.changing.set(true);
    let error = head.compose().await.err().unwrap();
    assert_eq!(error.code, "configuration_changed");
    assert!(requests().contains(&head.agent));
    plexus.changing.set(false);

    let (_, input) = head.compose().await.unwrap();
    let current = || {
        head.runtime
            .ensure_plugins_unchanged(&head.agent, input.plugins_listed_at)
    };
    current().unwrap();
    assert!(requests().is_empty());
    crate::plugin_access::mark_changed(&head.agent);
    assert_eq!(current().unwrap_err().code, "configuration_changed");
    assert!(requests().contains(&head.agent));
}

#[tokio::test]
async fn a_shadow_seen_by_any_reader_marks_the_plan() {
    let _lock = prefrontal_base::knowhow::TEST_ENV_LOCK.lock().unwrap();
    let _persona = use_configuration_fixture(true);
    let _plexus = use_plugin_fixture(|_| Err("not running".into()));
    let head = Head::new();
    let _home = sandbox_home(head.home.path());
    head.write_skill(head.home.path(), "notes", "Shared notes");
    head.choose("Shared notes", "pinned").await;
    let (plan, input) = head.compose().await.unwrap();
    head.accept(&plan, &input.guard);
    let store = &head.runtime.store;
    store
        .mark_runner_head_adopted(&head.agent, &plan.identity, 5)
        .unwrap();
    assert_eq!(store.live_runner_head_bindings().unwrap().len(), 1);
    let catalog =
        crate::persona_selection_test_support::catalog_fixture(&head.runtime, &head.root).consumer;
    let follow = head.runtime.follow_catalog_plan_changes(&catalog);
    let change = async {
        // Let the follower compare once before anything changes.
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(!head.pending());
        head.write_skill(&head.root, "notes", "Project notes");
        head.read().await;
        while !head.pending() {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    };
    tokio::select! {
        () = follow => panic!("the follower stopped"),
        changed = tokio::time::timeout(std::time::Duration::from_secs(20), change) => {
            changed.expect("the shadowed pin was never marked");
        }
    }
}

/// The follower takes over updates of a private persona's base before it
/// compares the plans, so the same wake marks the Fonso's plan. A renewal that
/// had to wait comes without another catalog change and marks it as well.
#[tokio::test(start_paused = true)]
async fn an_update_of_a_private_personas_base_marks_the_plan_in_the_same_pass() {
    use crate::persona_selection_test_support::{catalog_fixture, picker_catalog_pins};
    use std::time::Duration;

    let _lock = prefrontal_base::knowhow::TEST_ENV_LOCK.lock().unwrap();
    let _plexus = use_plugin_fixture(|_| Err("not running".into()));
    let head = Head::new();
    let _home = sandbox_home(head.home.path());
    let store = &head.runtime.store;
    let catalog = catalog_fixture(&head.runtime, &head.root);
    let mut pins = picker_catalog_pins(&head.root).to_vec();
    catalog.publish(3, &pins).await;
    let saved = head
        .runtime
        .dispatch_persona_authoring(
            "persona.save",
            json!({"request_key":"own", "slug":"own", "title":"Own", "summary":"My own.",
                "prompt":"Mine.\n", "extends":"@example/persona", "capabilities":[],
                "skills":[], "flows":[], "options":[]}),
        )
        .unwrap();
    let digest = saved["digest"].as_str().unwrap();
    let bytes = store.private_persona(digest).unwrap().unwrap().bytes;
    store
        .import_local_persona_pin_for_test(&head.agent, &bytes)
        .unwrap();
    let mut update = |generation: i64, version: &str| {
        let manifest = json!({"schema":"ck-package/v1", "name":"@example/base", "version":version,
            "kind":"persona", "summary":"Catalog base.", "license":"MIT",
            "source":"https://example.test/personas", "requires":{"capabilities":[], "packages":{}},
            "body":{"prompt":"prompt.jinja", "capabilities":[], "skills":[], "flows":[]}});
        *pins.last_mut().unwrap() = crate::persona_selection_test_support::package_pin(
            &head.root,
            manifest,
            None,
            "Updated base.",
            false,
        );
        (generation, pins.clone())
    };
    let accept = || async {
        let (plan, input) = head.compose().await.unwrap();
        head.accept(&plan, &input.guard);
        store
            .mark_runner_head_adopted(&head.agent, &plan.identity, 5)
            .unwrap();
        assert!(!head.pending());
    };
    accept().await;

    let (generation, pins) = update(4, "1.3.0");
    catalog.publish(generation, &pins).await;
    {
        let follow = head.runtime.follow_catalog_plan_changes(&catalog.consumer);
        tokio::pin!(follow);
        tokio::select! {
            () = &mut follow => panic!("the follower stopped"),
            // Shorter than the wait before a retry.
            () = tokio::time::sleep(Duration::from_secs(1)) => {}
        }
        assert!(head.pending(), "the first pass renews and marks");
    }
    accept().await;

    store
        .hold_private_persona_edit_for_test(&head.agent, true)
        .unwrap();
    let (generation, pins) = update(5, "1.4.0");
    catalog.publish(generation, &pins).await;
    let follow = head.runtime.follow_catalog_plan_changes(&catalog.consumer);
    tokio::pin!(follow);
    tokio::select! {
        () = &mut follow => panic!("the follower stopped"),
        () = tokio::time::sleep(Duration::from_secs(1)) => {}
    }
    assert!(!head.pending());
    store
        .hold_private_persona_edit_for_test(&head.agent, false)
        .unwrap();
    tokio::select! {
        () = &mut follow => panic!("the follower stopped"),
        () = tokio::time::sleep(crate::persona_authoring::RENEWAL_RETRY * 2) => {}
    }
    assert!(head.pending(), "the retried renewal marks the plan too");
}

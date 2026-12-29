use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::path::Path;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use prefrontal_base::bus::event_readers::{
    EventReader as _, PluginAccessChange, PluginAccessState,
};
use prefrontal_base::fetch_plan::head_selection::HeadSelection;
use prefrontal_core_module::agent_configuration::{
    skill_watch_counters,
    test_support::{use_configuration_fixture, use_plugin_fixture},
    ReadRequest, WATCH,
};
use prefrontal_core_store::agent_registry::AgentRole;
use prefrontal_core_store::runner_head::RunnerHeadBinding;
use serde_json::{json, Value};
use subc_client_rs::test_support::ModuleHarness;
use subc_client_rs::RouteHandle;
use subc_protocol::{Frame, FrameType};

use crate::CoreState;

struct Fixture {
    state: Arc<CoreState>,
    module: ModuleHarness,
    route: RouteHandle,
}

impl Fixture {
    async fn new() -> (Self, std::path::PathBuf) {
        let (handler, root) = crate::bind_identity_tests::initialized_handler_at();
        let state = handler.state().unwrap();
        let mut module = ModuleHarness::start(|_| handler, std::iter::empty()).await;
        let route = module
            .bind_route(crate::operator_app_authority::desktop_bind_request(
                12,
                "ck-desktop",
                "inventory-watch-test",
            ))
            .await;
        (
            Self {
                state,
                module,
                route,
            },
            root,
        )
    }

    fn seed(&self, agent: &str) {
        self.state
            .store
            .seed_board_boot_agent_for_tests(agent, agent, AgentRole::Head)
            .unwrap();
    }

    #[cfg(unix)]
    fn apply_plan(&self, agent: &str, project: &Path, selection: HeadSelection) {
        self.state
            .store
            .record_typed_runner_head_plan_mode(
                &RunnerHeadBinding {
                    agent_id: agent.into(),
                    runner_module: "runner".into(),
                    harness: "opencode".into(),
                    native_session: agent.into(),
                    project_root: project.to_string_lossy().into_owned(),
                    model: json!({}),
                    plan: json!({"system_text_items":[{
                        "provider":prefrontal_core::MODULE_ID,
                        "params":{"head_selection":selection},
                    }]}),
                    plan_identity: "applied-plan".into(),
                    host_started_at_ms: None,
                    adopted_at_ms: None,
                },
                false,
                1,
            )
            .unwrap();
    }

    fn identity_table(&self) -> &'static str {
        if self.state.store.is_agent_identity_cut() {
            "agent_identity_replica_agent"
        } else {
            "agent"
        }
    }

    async fn watch(&mut self, agent: &str) -> u64 {
        let request = json!({"method": WATCH, "params": {"agentId": agent}});
        let id = self
            .module
            .send_request(self.route, request.to_string().into_bytes())
            .await;
        self.hint(id, agent, "resync").await;
        id
    }

    async fn frame(&mut self, id: u64) -> Frame {
        let frame = tokio::time::timeout(Duration::from_secs(10), self.module.next_frame())
            .await
            .expect("watch frame timed out")
            .expect("watch connection closed");
        assert_eq!(frame.header.corr, id);
        assert_eq!(frame.header.channel, self.route.channel);
        frame
    }

    async fn hint(&mut self, id: u64, agent: &str, kind: &str) {
        let frame = self.frame(id).await;
        assert_eq!(frame.header.ty, FrameType::StreamData, "{:?}", frame.body);
        let body: Value = serde_json::from_slice(&frame.body).unwrap();
        assert_eq!(body, json!({"kind":kind, "agentId":agent, "revision":0}));
    }

    async fn quiet(&mut self) {
        let frame =
            tokio::time::timeout(Duration::from_millis(150), self.module.next_frame()).await;
        assert!(frame.is_err(), "unexpected watch frame: {frame:?}");
    }

    async fn read(&self, agent: &str) -> Value {
        self.state
            .manager
            .read_agent_configuration(ReadRequest {
                agent_id: agent.into(),
            })
            .await
            .unwrap()["skillInventory"]
            .clone()
    }

    async fn skills_changed(&self, agent: &str, revision: &str) {
        self.state
            .manager
            .plugin_skills_changed(
                json!({"agent_id":agent,"revision":revision})
                    .to_string()
                    .as_bytes(),
            )
            .await
            .unwrap();
    }

    async fn grant_changed(&self, agent: &str) {
        self.state
            .manager
            .plugin_access_changed(PluginAccessChange {
                agent_id: agent.into(),
                package: "@local/plugin-teamdocs".into(),
                state: PluginAccessState::Granted,
                grant_instance: None,
                cause: None,
                title: None,
                summary: None,
                request: None,
                message_id: "watch-grant-fixture".into(),
            })
            .await
            .unwrap();
    }
}

type ListCounts = Rc<RefCell<BTreeMap<(String, String), usize>>>;

fn plexus(revision: Rc<Cell<&'static str>>, counts: ListCounts) -> impl Drop {
    use_plugin_fixture(move |request| {
        let agent = request["params"]["agent_id"].as_str().unwrap();
        let method = request["method"].as_str().unwrap();
        *counts
            .borrow_mut()
            .entry((agent.into(), method.into()))
            .or_default() += 1;
        Ok(match method {
            "plugin_access.list" => json!({"result":{"plugins":[]}}),
            "plugin_skills.list" => json!({"result":{
                "revision":revision.get(), "skills":[], "unavailable_sources":[]
            }}),
            _ => panic!("a configuration watch must not call {method}"),
        })
    })
}

fn assert_lists(counts: &ListCounts, agent: &str, expected: usize) {
    for method in ["plugin_access.list", "plugin_skills.list"] {
        assert_eq!(
            counts.borrow().get(&(agent.into(), method.into())),
            Some(&expected),
            "{agent}: {method}"
        );
    }
}

#[cfg(unix)]
fn sandbox_home(path: &Path) -> impl Drop {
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

#[cfg(unix)]
fn bundle(home: &Path, body: &str) {
    let folder = home.join(".agents/skills/watch-test-skill");
    std::fs::create_dir_all(&folder).unwrap();
    std::fs::write(
        folder.join("SKILL.md"),
        format!("---\nname: watch-test-skill\ndescription: Watch test skill\n---\n{body}\n"),
    )
    .unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn local_observations_and_plugin_revisions_recheck_only_the_target_watch() {
    use prefrontal_base::catalog_blob::digest;

    let _home_lock = prefrontal_base::knowhow::TEST_ENV_LOCK.lock().unwrap();
    let _persona = use_configuration_fixture(true);
    let (mut fixture, root) = Fixture::new().await;
    let _home = sandbox_home(&root);
    let a = "agent_watch_alpha";
    let b = "agent_watch_beta";
    fixture.seed(a);
    fixture.seed(b);
    let revision = Rc::new(Cell::new("revision-one"));
    let counts = ListCounts::default();
    let _plexus = plexus(revision.clone(), counts.clone());
    let first = fixture.watch(a).await;
    let _second = fixture.watch(b).await;
    let before = fixture.read(a).await;
    let (plugin, local, _) = skill_watch_counters(a);
    let other = skill_watch_counters(b);
    assert_lists(&counts, a, 2);
    assert_lists(&counts, b, 1);

    bundle(&root, "First body");
    let added = fixture.read(a).await;
    assert_ne!(before["revision"], added["revision"]);
    fixture.hint(first, a, "changed").await;
    assert_eq!(skill_watch_counters(a), (plugin, local + 1, 0));
    assert_eq!(skill_watch_counters(b), other);
    fixture.quiet().await;
    assert_lists(&counts, a, 4);
    assert_lists(&counts, b, 1);

    bundle(&root, "Edited body with the same metadata");
    assert_eq!(fixture.read(a).await["revision"], added["revision"]);
    fixture.quiet().await;
    assert_lists(&counts, a, 5);
    assert_lists(&counts, b, 1);

    let dir = root.join(".agents/skills/watch-test-skill");
    let sha = digest(&std::fs::read(dir.join("SKILL.md")).unwrap());
    let hash = digest(format!("100644 {sha} SKILL.md\n").as_bytes());
    let write_marker = |commit: &str| {
        std::fs::write(
            dir.join(".prefrontal-github-skill.json"),
            json!({
                "name":"github:example/skills#watch-test-skill", "commit":commit.repeat(40),
                "content_sha256":hash,
            })
            .to_string(),
        )
        .unwrap();
    };
    write_marker("1");
    let marked = fixture.read(a).await;
    fixture.hint(first, a, "changed").await;
    write_marker("2");
    let replaced = fixture.read(a).await;
    assert_ne!(marked["revision"], replaced["revision"]);
    assert_eq!(marked["items"], replaced["items"]);
    fixture.hint(first, a, "changed").await;
    assert_lists(&counts, a, 9);
    assert_lists(&counts, b, 1);

    revision.set("revision-two");
    fixture.skills_changed(a, revision.get()).await;
    fixture.hint(first, a, "changed").await;
    let after = fixture.read(a).await;
    assert_ne!(after["revision"], replaced["revision"]);
    assert_eq!(after["items"], replaced["items"]);
    fixture.quiet().await;
    assert_lists(&counts, a, 11);
    assert_lists(&counts, b, 1);
    assert_eq!(skill_watch_counters(a), (plugin + 1, local + 3, 0));
}

#[tokio::test]
async fn unchanged_skill_invalidation_is_silent_but_legacy_grant_is_not() {
    let _persona = use_configuration_fixture(true);
    let (mut fixture, _) = Fixture::new().await;
    let agent = "agent_watch_grant";
    fixture.seed(agent);
    let counts = ListCounts::default();
    let _plexus = plexus(Rc::new(Cell::new("same-revision")), counts.clone());
    let watch = fixture.watch(agent).await;

    fixture.skills_changed(agent, "same-revision").await;
    fixture.quiet().await;
    assert_lists(&counts, agent, 2);

    fixture.skills_changed(agent, "same-revision").await;
    fixture.grant_changed(agent).await;
    fixture.hint(watch, agent, "changed").await;
    fixture.quiet().await;
    assert_lists(&counts, agent, 3);
}

#[tokio::test]
async fn open_watch_ends_with_the_target_refusal_without_listing_again() {
    let _persona = use_configuration_fixture(true);
    let (mut fixture, _) = Fixture::new().await;
    let agent = "agent_watch_role";
    fixture.seed(agent);
    let counts = ListCounts::default();
    let _plexus = plexus(Rc::new(Cell::new("fixture-revision")), counts.clone());
    let watch = fixture.watch(agent).await;

    let store = &fixture.state.store;
    let table = fixture.identity_table();
    store
        .with_board_write_for_test(|conn| {
            conn.execute(
                &format!("UPDATE {table} SET role='assistant', project_id=NULL WHERE agent_id=?1"),
                [agent],
            )
        })
        .unwrap();
    let frame = fixture.frame(watch).await;
    assert_eq!(frame.header.ty, FrameType::Error);
    let body: Value = serde_json::from_slice(&frame.body).unwrap();
    assert_eq!(body["code"], "agent_not_head");
    assert_lists(&counts, agent, 1);
}

#[cfg(unix)]
#[tokio::test]
async fn unrelated_table_writes_do_not_discover_skills_or_list_plugins() {
    let _home_lock = prefrontal_base::knowhow::TEST_ENV_LOCK.lock().unwrap();
    let _persona = use_configuration_fixture(true);
    let (mut fixture, root) = Fixture::new().await;
    let _home = sandbox_home(&root);
    let agent = "agent_watch_own";
    let other = "agent_watch_other";
    fixture.seed(agent);
    fixture.seed(other);
    fixture.apply_plan(agent, &root, HeadSelection::default());
    fixture.apply_plan(other, &root, HeadSelection::default());
    let counts = ListCounts::default();
    let _plexus = plexus(Rc::new(Cell::new("fixture-revision")), counts.clone());
    let watch = fixture.watch(agent).await;
    let counters = skill_watch_counters(agent);
    let store = Arc::clone(&fixture.state.store);
    let mut state = super::store_state(&store, agent, None).unwrap();

    // If an unrelated store write scans for this agent, it will find this skill.
    bundle(&root, "Unobserved new skill");
    let table = fixture.identity_table();
    for sql in [
        "UPDATE runner_head_state SET baseline_accepted=42 WHERE agent_id=?1".to_owned(),
        format!("UPDATE {table} SET updated_at_ms=42 WHERE agent_id=?1"),
    ] {
        assert_eq!(
            fixture
                .state
                .store
                .with_board_write_for_test(|conn| conn.execute(&sql, [other]))
                .unwrap(),
            1
        );
        fixture.quiet().await;
        assert_lists(&counts, agent, 1);
        assert_eq!(skill_watch_counters(agent), counters);
        let before = prefrontal_core_store::runner_head::binding_payload_reads_on_this_thread();
        state = super::store_state(&store, agent, Some(&state)).unwrap();
        assert_eq!(
            prefrontal_core_store::runner_head::binding_payload_reads_on_this_thread(),
            before
        );
    }

    let _ = fixture.read(agent).await;
    fixture.hint(watch, agent, "changed").await;
    assert_lists(&counts, agent, 3);
}

#[cfg(unix)]
#[tokio::test]
async fn applied_pin_changes_the_watch_without_changing_the_inventory_token() {
    let _home_lock = prefrontal_base::knowhow::TEST_ENV_LOCK.lock().unwrap();
    let _persona = use_configuration_fixture(true);
    let (mut fixture, root) = Fixture::new().await;
    let _home = sandbox_home(&root);
    bundle(&root, "Reference body");
    let agent = "agent_watch_applied_pin";
    fixture.seed(agent);
    let counts = ListCounts::default();
    let _plexus = plexus(Rc::new(Cell::new("fixture-revision")), counts.clone());
    let watch = fixture.watch(agent).await;
    let before = fixture.read(agent).await;
    let state = |inventory: &Value| {
        inventory["items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|item| item["description"] == "Watch test skill")
            .expect("the shared skill is listed")["pinState"]
            .clone()
    };
    assert_eq!(state(&before), "unknown");

    let mut selection = HeadSelection::default();
    selection
        .pinned_skills
        .insert("watch-test-skill".into(), "Watch test skill".into());
    let project = root.join("project");
    std::fs::create_dir(&project).unwrap();
    fixture.apply_plan(agent, &project, selection.clone());

    fixture.hint(watch, agent, "changed").await;
    let after = fixture.read(agent).await;
    assert_eq!(after["revision"], before["revision"]);
    assert_eq!(state(&after), "pending_remove");
    fixture.quiet().await;
    assert_lists(&counts, agent, 4);

    // A pin that no listed skill answers to changes no row, but the plan
    // the Fonso runs did change.
    selection
        .pinned_skills
        .insert("skill-without-a-row".into(), "Skill without a row".into());
    fixture.apply_plan(agent, &project, selection);
    fixture.hint(watch, agent, "changed").await;
    let unlisted = fixture.read(agent).await;
    assert_eq!(unlisted, after);
    fixture.quiet().await;
    assert_lists(&counts, agent, 6);
}

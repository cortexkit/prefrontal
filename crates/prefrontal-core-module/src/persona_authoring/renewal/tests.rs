use std::cell::Cell;
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;

use serde_json::{json, Value};
use subc_protocol::ErrorBody;

use super::{RenewalPass, RENEWAL_RETRY};
use crate::log_capture::LogCapture;
use crate::manager_runtime::ManagerRuntime;
use crate::persona_authoring::{DELETE, LIST, PREVIEW, READ, REQUEST_STATUS, SAVE};
use crate::persona_selection_test_support::{
    catalog_fixture, package_pin, package_pin_from_bytes, CatalogFixture,
};
use crate::runtime_tests::consult_worktree::consult::FakeRouteCooldownRecorder;

const GROUND: &str = "@example/persona-ground";
const COACH: &str = "@example/persona-coach";
const FLOW: &str = "@example/flow-practice";
const SKILL: &str = "@example/skill-scales";
const HEAD_BASE: &str = "@cortexkit/persona-base";

/// A computer whose own persona builds on `COACH`, which builds on `GROUND`.
struct Computer {
    runtime: Arc<ManagerRuntime>,
    root: PathBuf,
    catalog: CatalogFixture,
    generation: Cell<i64>,
}

/// The versions installed at one moment. The instructions of a persona name its
/// version, so a composed text shows which one it was compiled with.
#[derive(Clone)]
struct Installed {
    ground: &'static str,
    coach: &'static str,
    flow: &'static str,
    skill: &'static str,
    head_base: &'static str,
    options: Value,
    capabilities: Value,
    coach_flows: Vec<&'static str>,
}

impl Default for Installed {
    fn default() -> Self {
        Self {
            ground: "1.0.0",
            coach: "1.0.0",
            flow: "1.0.0",
            skill: "1.0.0",
            head_base: "1.4.0",
            options: json!([tone(&["warm", "firm"])]),
            capabilities: json!([]),
            coach_flows: vec![FLOW],
        }
    }
}

fn tone(values: &[&str]) -> Value {
    let values: Vec<_> = values
        .iter()
        .map(|id| json!({"id":id, "title":id.to_uppercase()}))
        .collect();
    json!({"id":"tone", "title":"Tone", "default":"warm", "values":values})
}

fn flow_pin(name: &str, version: &str) -> Value {
    json!({"name":name, "kind":"flow", "version":version})
}

impl Installed {
    fn pins(&self, root: &std::path::Path) -> Vec<Value> {
        let persona = |name: &str, version: &str, extends: Option<&str>, requires, body: Value| {
            let mut whole =
                json!({"prompt":"PROMPT.md", "capabilities":[], "skills":[], "flows":[]});
            for (field, value) in body.as_object().unwrap() {
                whole[field] = value.clone();
            }
            package_pin(
                root,
                json!({"schema":"ck-package/v1", "kind":"persona", "name":name, "version":version,
                    "summary":"Renewal fixture", "license":"MIT", "source":"https://example.test/personas",
                    "requires":{"capabilities":[], "packages":requires}, "body":whole}),
                extends,
                &format!("{name} {version}\n"),
                true,
            )
        };
        let ground_major = self.ground.split('.').next().unwrap();
        let mut coach_requires = json!({GROUND:format!("^{ground_major}")});
        for flow in &self.coach_flows {
            coach_requires[*flow] = json!("^1");
        }
        let flows: Vec<_> = self
            .coach_flows
            .iter()
            .map(|flow| json!({"flow":flow, "need":"optional"}))
            .collect();
        let text = b"---\nname: scales\ndescription: Practise scales\n---\n\nPractise.\n";
        let skill = json!({"schema":"ck-package/v1", "name":SKILL, "kind":"skill", "version":self.skill,
            "summary":"Renewal skill fixture", "license":"MIT", "source":"https://example.test/",
            "requires":{"capabilities":[], "packages":{}},
            "files":[{"path":"SKILL.md", "bytes":text.len(), "sha256":prefrontal_base::catalog_blob::digest(text)}],
            "body":{"entry":"SKILL.md", "audience":"developer", "scripts":[]}});
        vec![
            persona(HEAD_BASE, self.head_base, None, json!({}), json!({})),
            persona(GROUND, self.ground, None, json!({}), json!({})),
            persona(
                COACH,
                self.coach,
                Some(GROUND),
                coach_requires,
                json!({"options":self.options, "capabilities":self.capabilities, "flows":flows}),
            ),
            package_pin_from_bytes(root, &serde_json::to_vec(&skill).unwrap(), text, true),
            flow_pin(FLOW, self.flow),
        ]
    }
}

impl Computer {
    async fn new() -> Self {
        let runtime = crate::manager_runtime::tests::runtime();
        let root = runtime.data_dir().unwrap().to_path_buf();
        let catalog = catalog_fixture(&runtime, &root);
        let computer = Self {
            runtime,
            root,
            catalog,
            generation: Cell::new(3),
        };
        computer.install(&Installed::default()).await;
        computer
    }

    /// Prefrontal started again on the same store. It has read nothing yet.
    fn restarted(self) -> Self {
        let context = &self.runtime.core_ctx;
        let runtime = Arc::new(ManagerRuntime::new_with_cooldown_for_tests(
            self.runtime.store.clone(),
            self.root.join("conn.json"),
            context.sqlite_path.clone(),
            self.root.clone(),
            Arc::new(FakeRouteCooldownRecorder::default()),
        ));
        let catalog = catalog_fixture(&runtime, &self.root);
        Self {
            runtime,
            catalog,
            ..self
        }
    }

    fn next_generation(&self) -> i64 {
        self.generation.replace(self.generation.get() + 1)
    }

    async fn install(&self, installed: &Installed) {
        self.catalog
            .publish(self.next_generation(), &installed.pins(&self.root))
            .await;
    }

    fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody> {
        self.runtime.dispatch_persona_authoring(method, params)
    }

    fn create(&self, slug: &str, change: Value) -> String {
        let mut params = json!({"request_key":slug, "slug":slug, "title":"My coach",
            "summary":"Coaches me.", "prompt":"Speak gently.\n", "extends":COACH,
            "capabilities":[], "skills":[{"skill":SKILL, "need":"optional", "delivery":"search"}],
            "flows":[{"flow":FLOW, "need":"optional"}], "options":[]});
        for (field, value) in change.as_object().unwrap() {
            params[field] = value.clone();
        }
        digest(&self.call(SAVE, params).unwrap())
    }

    fn save(&self, read: &Value, prompt: &str) -> Result<Value, ErrorBody> {
        self.call(SAVE, save_request(read, prompt))
    }

    fn read(&self, digest: &str) -> Value {
        self.call(READ, json!({"digest":digest})).unwrap()
    }

    fn rows(&self) -> Vec<Value> {
        self.call(LIST, json!({})).unwrap()["personas"]
            .as_array()
            .unwrap()
            .clone()
    }

    fn row(&self, digest: &str) -> Value {
        self.rows()
            .into_iter()
            .find(|row| row["digest"] == digest)
            .unwrap()
    }

    fn latest(&self) -> Value {
        let mut latest = self.rows();
        latest.retain(|row| row["latest"] == true);
        assert_eq!(latest.len(), 1);
        latest.remove(0)
    }

    fn instructions(&self, digest: &str) -> String {
        self.call(PREVIEW, json!({"digest":digest})).unwrap()["instructions"]
            .as_str()
            .unwrap()
            .to_owned()
    }

    fn use_for_new_head(&self, digest: &str) -> String {
        let agent = crate::runner_head_runtime::persona_option_test_head(&self.runtime);
        let store = &self.runtime.store;
        let bytes = store.private_persona(digest).unwrap().unwrap().bytes;
        store
            .import_local_persona_pin_for_test(&agent, &bytes)
            .unwrap();
        agent
    }

    fn used_by(&self, agent: &str) -> String {
        self.runtime
            .store
            .agent_local_persona(agent)
            .unwrap()
            .unwrap()
            .digest
    }

    fn set_slots(&self, slot: &str) {
        let other = "@example/persona-other";
        self.runtime
            .store
            .set_quick_session_personas([slot, other, other])
            .unwrap();
    }

    fn slot(&self) -> String {
        let [slot, _, _] = self
            .runtime
            .store
            .quick_session_personas()
            .unwrap()
            .unwrap();
        slot
    }

    /// The first pass of a started Prefrontal.
    async fn start(&self) {
        let following = self
            .runtime
            .follow_catalog_plan_changes(&self.catalog.consumer);
        tokio::pin!(following);
        assert!(futures_util::poll!(following).is_pending());
    }
}

fn save_request(read: &Value, prompt: &str) -> Value {
    json!({"request_key":format!("{}-{prompt}", read["digest"]), "digest":read["digest"],
        "title":read["title"], "summary":read["summary"], "prompt":prompt,
        "body":read["body"], "requires":read["requires"]})
}

fn members(value: &Value) -> Vec<&str> {
    let mut members: Vec<_> = value
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    members.sort_unstable();
    members
}

fn digest(value: &Value) -> String {
    value["digest"].as_str().unwrap().to_owned()
}

async fn until(
    mut following: Pin<&mut impl Future<Output = ()>>,
    what: &str,
    reached: impl Fn() -> bool,
) {
    let reached = async {
        while !reached() {
            // Each look reads the store, and a paused clock takes every step of
            // the wait at once: at 5 ms, a retry after 30 s read it 6,000 times.
            tokio::time::sleep(RENEWAL_RETRY / 100).await;
        }
    };
    tokio::select! {
        () = &mut following => panic!("the follower stopped"),
        done = tokio::time::timeout(RENEWAL_RETRY * 4, reached) => done.expect(what),
    }
}

#[tokio::test]
async fn a_compatible_update_renews_the_persona_once_and_moves_its_users() {
    let computer = Computer::new().await;
    let first = computer.create("coach", json!({}));
    let agent = computer.use_for_new_head(&first);
    let old_slot = computer.row(&first)["slot"].as_str().unwrap().to_owned();
    computer.set_slots(&old_slot);
    let before = computer.read(&first);
    computer.start().await;
    assert_eq!(computer.rows().len(), 1, "nothing was updated yet");

    computer
        .install(&Installed {
            coach: "1.1.0",
            ..Default::default()
        })
        .await;
    computer.start().await;

    assert_eq!(computer.rows().len(), 2);
    let latest = computer.latest();
    let renewed = digest(&latest);
    assert_eq!(
        (&latest["version"], &latest["renewed"]),
        (&json!(2), &json!(true))
    );
    assert_eq!(
        computer.instructions(&renewed),
        format!("{GROUND} 1.0.0\n{COACH} 1.1.0\nSpeak gently.")
    );
    let after = computer.read(&renewed);
    for field in ["title", "summary", "prompt", "body", "forked_from"] {
        assert_eq!(after[field], before[field], "{field}");
    }
    assert_eq!(after["renewed"], true);
    assert_eq!(after["edited_from"], json!(first));
    assert_eq!(after["requires"]["packages"][COACH], "1.1.0");
    assert_eq!(computer.used_by(&agent), renewed);
    assert_eq!(computer.slot(), latest["slot"]);
    let old = computer.row(&first);
    for field in ["renewed", "update"] {
        assert!(old.get(field).is_none(), "{old}");
        assert!(before.get(field).is_none(), "{before}");
    }
    assert!(latest.get("update").is_none(), "{latest}");

    computer.start().await;
    assert_eq!(computer.rows().len(), 2, "a second pass changes nothing");
}

#[tokio::test]
async fn an_update_while_prefrontal_runs_is_taken_over_at_once() {
    let computer = Computer::new().await;
    computer.create("coach", json!({}));
    let following = computer
        .runtime
        .follow_catalog_plan_changes(&computer.catalog.consumer);
    tokio::pin!(following);
    assert!(futures_util::poll!(following.as_mut()).is_pending());
    computer
        .install(&Installed {
            coach: "1.1.0",
            ..Default::default()
        })
        .await;
    tokio::time::timeout(
        RENEWAL_RETRY / 3,
        until(following, "renewed after the change", || {
            computer.latest()["renewed"] == true
        }),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn only_the_personas_of_the_whole_chain_count() {
    let computer = Computer::new().await;
    computer.create("coach", json!({}));
    let tools = Installed {
        flow: "1.1.0",
        skill: "1.1.0",
        ..Default::default()
    };
    computer.install(&tools).await;
    computer.start().await;
    assert_eq!(computer.rows().len(), 1);

    computer
        .install(&Installed {
            ground: "1.1.0",
            ..tools
        })
        .await;
    computer.start().await;
    assert_eq!(computer.rows().len(), 2);
    assert_eq!(
        computer.instructions(&digest(&computer.latest())),
        format!("{GROUND} 1.1.0\n{COACH} 1.0.0\nSpeak gently.")
    );
}

#[tokio::test]
async fn an_update_that_needs_the_person_saves_nothing_and_says_why() {
    let computer = Computer::new().await;
    let own_default = json!({"options":[{"id":"tone", "title":"Tone", "default":"firm",
        "values":tone(&["warm", "firm"])["values"]}]});
    let first = computer.create("coach", own_default);
    let agent = computer.use_for_new_head(&first);
    let update =
        |to: &str, reason: &str| json!({"package":COACH, "from":"1.0.0", "to":to, "reason":reason});
    for (installed, expected) in [
        (
            Installed {
                coach: "2.0.0",
                ground: "1.1.0",
                ..Default::default()
            },
            update("2.0.0", "major_version"),
        ),
        (
            Installed {
                coach: "1.1.0",
                options: json!([tone(&["warm", "calm"])]),
                ..Default::default()
            },
            update("1.1.0", "persona_option_changed"),
        ),
    ] {
        computer.install(&installed).await;
        computer.start().await;
        let rows = computer.rows();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["update"], expected);
        assert_eq!(rows[0]["selectable"], true);
        assert_eq!(computer.used_by(&agent), first);
        let plan = computer
            .runtime
            .capture_head_plan_input(&agent, &computer.root)
            .unwrap()
            .unwrap();
        let revision = plan.guard.persona.unwrap();
        assert!(revision
            .template_bundle_json
            .contains(&format!("{COACH} 1.0.0")));
    }

    // The person's edit takes the update, and the row stops asking for one.
    computer
        .install(&Installed {
            coach: "2.0.0",
            ..Default::default()
        })
        .await;
    let edited = computer
        .save(&computer.read(&first), "Speak firmly.\n")
        .unwrap();
    let latest = computer.latest();
    assert_eq!(latest["digest"], edited["digest"]);
    assert!(latest.get("update").is_none(), "{latest}");
    assert!(latest.get("renewed").is_none(), "{latest}");
}

#[tokio::test]
async fn saving_the_unchanged_persona_takes_the_update_that_waits() {
    let computer = Computer::new().await;
    let first = computer.create("coach", json!({}));
    let agent = computer.use_for_new_head(&first);
    computer
        .install(&Installed {
            coach: "2.0.0",
            ..Default::default()
        })
        .await;
    computer.start().await;
    assert_eq!(computer.row(&first)["update"]["reason"], "major_version");

    // Until it is saved, the unchanged persona is shown as it is stored.
    let read = computer.read(&first);
    let stored = format!("{GROUND} 1.0.0\n{COACH} 1.0.0\nSpeak gently.");
    assert_eq!(computer.instructions(&first), stored);
    let saved = computer
        .save(&read, read["prompt"].as_str().unwrap())
        .unwrap();
    assert_eq!(saved["version"], 2);
    let latest = computer.latest();
    assert_eq!(latest["digest"], saved["digest"]);
    assert!(latest.get("update").is_none(), "{latest}");
    assert!(
        latest.get("renewed").is_none(),
        "a person saved it: {latest}"
    );
    assert_eq!(json!(computer.used_by(&agent)), saved["digest"]);
    assert_eq!(
        computer.instructions(&digest(&saved)),
        format!("{GROUND} 1.0.0\n{COACH} 2.0.0\nSpeak gently.")
    );

    // With nothing left to take, the same save changes nothing again.
    let read = computer.read(&digest(&saved));
    let again = computer
        .save(&read, read["prompt"].as_str().unwrap())
        .unwrap();
    assert_eq!(again, saved);
    assert_eq!(computer.rows().len(), 2);
}

#[tokio::test]
async fn saving_the_unchanged_persona_is_refused_for_the_reason_its_row_names() {
    let computer = Computer::new().await;
    let own_default = json!({"options":[{"id":"tone", "title":"Tone", "default":"firm",
        "values":tone(&["warm", "firm"])["values"]}]});
    let first = computer.create("coach", own_default);
    computer
        .install(&Installed {
            coach: "1.1.0",
            options: json!([tone(&["warm", "calm"])]),
            ..Default::default()
        })
        .await;
    computer.start().await;
    let read = computer.read(&first);
    let error = computer
        .save(&read, read["prompt"].as_str().unwrap())
        .unwrap_err();
    assert_eq!(error.code, "persona_option_changed");
    assert_eq!(computer.row(&first)["update"]["reason"], json!(error.code));
    assert_eq!(computer.rows().len(), 1);
}

#[tokio::test]
async fn a_prompt_that_reads_a_dropped_option_waits_for_the_person() {
    let computer = Computer::new().await;
    computer.create("coach", json!({"prompt":"Be {{ options.tone }}.\n"}));
    computer
        .install(&Installed {
            coach: "1.1.0",
            options: json!([]),
            ..Default::default()
        })
        .await;
    computer.start().await;
    let rows = computer.rows();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["update"]["reason"], "persona_template_invalid");
}

#[tokio::test]
async fn a_slot_that_may_not_use_the_new_version_keeps_the_old_one() {
    let computer = Computer::new().await;
    let first = computer.create("coach", json!({}));
    let slot = computer.row(&first)["slot"].as_str().unwrap().to_owned();
    computer.set_slots(&slot);
    computer
        .install(&Installed {
            coach: "1.1.0",
            capabilities: json!([{"capability":"prefrontal:work/v1", "need":"mandatory"}]),
            ..Default::default()
        })
        .await;
    computer.start().await;
    assert_eq!(computer.slot(), slot);
    assert_eq!(
        computer.latest()["update"]["reason"],
        "persona_slot_ineligible"
    );

    computer.set_slots("@example/persona-other");
    assert!(computer.latest().get("update").is_none());
    computer.start().await;
    assert_eq!(computer.latest()["renewed"], true);
}

#[tokio::test]
async fn a_slot_on_an_older_version_does_not_hold_the_latest_back() {
    let computer = Computer::new().await;
    let first = computer.create("coach", json!({}));
    computer
        .save(&computer.read(&first), "Speak up.\n")
        .unwrap();
    let slot = computer.row(&first)["slot"].as_str().unwrap().to_owned();
    computer.set_slots(&slot);
    computer
        .install(&Installed {
            coach: "1.1.0",
            capabilities: json!([{"capability":"prefrontal:work/v1", "need":"mandatory"}]),
            ..Default::default()
        })
        .await;
    assert!(computer.latest().get("update").is_none());
    computer.start().await;
    let latest = computer.latest();
    assert_eq!(
        (&latest["version"], &latest["renewed"]),
        (&json!(3), &json!(true))
    );
    assert_eq!(computer.slot(), slot);
}

#[tokio::test]
async fn the_ancestor_with_the_new_major_version_is_named() {
    let computer = Computer::new().await;
    computer.create("coach", json!({}));
    computer
        .install(&Installed {
            coach: "1.1.0",
            ground: "2.0.0",
            ..Default::default()
        })
        .await;
    computer.start().await;
    assert_eq!(computer.rows().len(), 1);
    assert_eq!(
        computer.latest()["update"],
        json!({"package":GROUND, "from":"1.0.0", "to":"2.0.0", "reason":"major_version"})
    );
}

#[tokio::test]
async fn an_older_installed_version_is_left_alone() {
    let computer = Computer::new().await;
    computer
        .install(&Installed {
            coach: "1.1.0",
            ..Default::default()
        })
        .await;
    computer.create("coach", json!({}));
    computer.install(&Installed::default()).await;
    computer.start().await;
    let rows = computer.rows();
    assert_eq!(rows.len(), 1);
    assert!(rows[0].get("update").is_none(), "{}", rows[0]);
}

#[tokio::test]
async fn an_older_version_that_someone_chose_keeps_its_instructions() {
    let computer = Computer::new().await;
    let first = computer.create("coach", json!({}));
    let agent = computer.use_for_new_head(&first);
    let second = digest(
        &computer
            .save(&computer.read(&first), "Speak up.\n")
            .unwrap(),
    );
    assert_eq!(computer.used_by(&agent), second);
    computer
        .runtime
        .store
        .repoint_local_persona_pin_for_test(&agent, &first)
        .unwrap();
    computer
        .install(&Installed {
            coach: "1.1.0",
            ..Default::default()
        })
        .await;
    computer.start().await;
    let latest = computer.latest();
    assert_eq!(latest["version"], 3);
    assert_eq!(
        computer.read(&digest(&latest))["edited_from"],
        json!(second)
    );
    assert_eq!(computer.used_by(&agent), first);

    computer
        .install(&Installed {
            coach: "2.0.0",
            ..Default::default()
        })
        .await;
    assert_eq!(computer.latest()["update"]["reason"], "major_version");
    assert!(computer.row(&first).get("update").is_none());
}

#[tokio::test(start_paused = true)]
async fn a_moving_fonso_holds_its_persona_back_until_the_move_is_over() {
    let computer = Computer::new().await;
    let first = computer.create("coach", json!({}));
    let agent = computer.use_for_new_head(&first);
    let hold = |frozen| {
        computer
            .runtime
            .store
            .hold_private_persona_edit_for_test(&agent, frozen)
            .unwrap()
    };
    hold(true);
    computer
        .install(&Installed {
            coach: "1.1.0",
            ..Default::default()
        })
        .await;
    let following = computer
        .runtime
        .follow_catalog_plan_changes(&computer.catalog.consumer);
    tokio::pin!(following);
    tokio::select! {
        () = &mut following => panic!("the follower stopped"),
        () = tokio::time::sleep(RENEWAL_RETRY * 3) => {}
    }
    let rows = computer.rows();
    assert_eq!(rows.len(), 1);
    assert!(
        rows[0].get("update").is_none(),
        "no edit helps: {}",
        rows[0]
    );

    hold(false);
    until(following, "renewed after the move", || {
        computer.used_by(&agent) != first
    })
    .await;
    assert_eq!(computer.latest()["renewed"], true);
}

#[tokio::test(start_paused = true)]
async fn a_write_that_the_store_could_not_finish_is_tried_again() {
    let computer = Computer::new().await;
    computer.create("coach", json!({}));
    let sql = |sql: &'static str| {
        computer
            .runtime
            .store
            .with_board_write_for_test(|conn| conn.execute_batch(sql))
            .unwrap()
    };
    sql(
        "CREATE TRIGGER refuse_renewal BEFORE INSERT ON private_persona
         BEGIN SELECT RAISE(ABORT, 'fixture store is busy'); END;",
    );
    computer
        .install(&Installed {
            coach: "1.1.0",
            ..Default::default()
        })
        .await;
    let following = computer
        .runtime
        .follow_catalog_plan_changes(&computer.catalog.consumer);
    tokio::pin!(following);
    assert!(futures_util::poll!(following.as_mut()).is_pending());
    assert_eq!(computer.rows().len(), 1);
    sql("DROP TRIGGER refuse_renewal");
    until(following, "renewed by the retry", || {
        computer.rows().len() == 2
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn a_pass_that_could_not_read_the_personas_is_tried_again() {
    let computer = Computer::new().await;
    computer.create("coach", json!({}));
    let snapshot = |snapshot: &str| {
        computer
            .runtime
            .store
            .with_board_write_for_test(|conn| {
                conn.execute(
                    "UPDATE private_persona SET message_tool_snapshot_json=?1",
                    [snapshot],
                )
            })
            .unwrap()
    };
    // The store accepts this object, but no row with it can be read.
    assert_eq!(snapshot(r#"{"tone":1}"#), 1);
    assert!(computer.call(LIST, json!({})).is_err());
    computer
        .install(&Installed {
            coach: "1.1.0",
            ..Default::default()
        })
        .await;
    let following = computer
        .runtime
        .follow_catalog_plan_changes(&computer.catalog.consumer);
    tokio::pin!(following);
    assert!(futures_util::poll!(following.as_mut()).is_pending());
    snapshot("{}");
    assert_eq!(computer.rows().len(), 1);
    until(following, "renewed by the retry", || {
        computer.rows().len() == 2
    })
    .await;
}

#[tokio::test]
async fn an_app_that_opened_the_version_before_the_update_can_still_save() {
    let computer = Computer::new().await;
    let first = computer.create("coach", json!({}));
    let agent = computer.use_for_new_head(&first);
    let opened = computer.read(&first);
    for coach in ["1.1.0", "1.2.0"] {
        computer
            .install(&Installed {
                coach,
                ..Default::default()
            })
            .await;
        computer.start().await;
    }
    let renewed = computer.latest();
    assert_eq!(renewed["version"], 3);

    // The app sends the versions it read, and the text as it was.
    assert_eq!(opened["requires"]["packages"][COACH], "1.0.0");
    let unchanged = computer
        .save(&opened, opened["prompt"].as_str().unwrap())
        .unwrap();
    assert_eq!(unchanged["digest"], renewed["digest"]);
    assert_eq!(computer.rows().len(), 3);

    let edited = computer.save(&opened, "Speak slowly.\n").unwrap();
    assert_eq!(edited["version"], 4);
    let read = computer.read(&digest(&edited));
    assert_eq!(read["edited_from"], renewed["digest"]);
    assert!(read.get("renewed").is_none(), "{read}");
    assert_eq!(json!(computer.used_by(&agent)), edited["digest"]);
    assert_eq!(
        computer.instructions(&digest(&edited)),
        format!("{GROUND} 1.0.0\n{COACH} 1.2.0\nSpeak slowly.")
    );

    // Apps refuse an unknown member in these answers, so only a row of the list
    // and the answer of a read say that an update made a version.
    let request = json!({"request_key":"delete", "digest":renewed["digest"]});
    let recorded = computer
        .call(
            REQUEST_STATUS,
            json!({"operation":SAVE, "params":save_request(&opened, "Speak slowly.\n")}),
        )
        .unwrap();
    assert_eq!(members(&recorded), ["reply", "state"]);
    for answer in [&unchanged, &edited, &recorded["reply"]] {
        assert_eq!(members(answer), ["digest", "name", "version"]);
    }
    assert_eq!(members(&renewed["source"]), ["digest", "kind"]);

    // Both the version from before the updates and the renewed one are now
    // behind something that a person wrote.
    for stale in [opened, computer.read(&digest(&renewed))] {
        let error = computer.save(&stale, "Speak loudly.\n").unwrap_err();
        assert_eq!(error.code, "persona_edit_stale");
        assert_eq!(
            error.detail,
            Some(
                json!({"digest":stale["digest"], "latest_digest":edited["digest"], "latest_version":4})
            )
        );
    }
    assert_eq!(
        members(&computer.call(DELETE, request).unwrap()),
        ["digest"]
    );
}

#[tokio::test]
async fn an_update_from_while_prefrontal_was_stopped_is_taken_over_after_the_start() {
    let computer = Computer::new().await;
    let first = computer.create("coach", json!({}));
    let computer = computer.restarted();
    let following = computer
        .runtime
        .follow_catalog_plan_changes(&computer.catalog.consumer);
    tokio::pin!(following);
    assert!(futures_util::poll!(following.as_mut()).is_pending());
    assert_eq!(computer.rows().len(), 1, "no package is read yet");

    // Agents and Projects answers before Automations does.
    let updated = Installed {
        coach: "1.1.0",
        ..Default::default()
    };
    computer
        .catalog
        .publish_before_flows(computer.next_generation(), &updated.pins(&computer.root))
        .await;
    assert!(futures_util::poll!(following.as_mut()).is_pending());
    let row = computer.latest();
    assert_eq!(row["digest"], json!(first));
    assert!(row.get("update").is_none(), "nothing is known yet: {row}");

    computer
        .catalog
        .consumer
        .read_installed_flows()
        .await
        .unwrap();
    until(following, "renewed once the flows are read", || {
        computer.rows().len() == 2
    })
    .await;
    assert_eq!(computer.latest()["renewed"], true);
}

#[tokio::test]
async fn a_new_flow_of_the_base_that_arrives_later_lets_the_update_through() {
    let computer = Computer::new().await;
    computer.create("coach", json!({}));
    let later = "@example/flow-recital";
    let updated = Installed {
        coach: "1.1.0",
        coach_flows: vec![FLOW, later],
        ..Default::default()
    };
    let following = computer
        .runtime
        .follow_catalog_plan_changes(&computer.catalog.consumer);
    tokio::pin!(following);
    assert!(futures_util::poll!(following.as_mut()).is_pending());
    computer.install(&updated).await;
    // This runs the pass for the update, before the flow arrives. Without it the
    // next pass could see both at once and prove nothing about the flow list.
    assert!(futures_util::poll!(following.as_mut()).is_pending());
    assert_eq!(
        computer.latest()["update"]["reason"],
        "persona_dependency_missing"
    );
    computer
        .catalog
        .publish_installed_flows(
            &[FLOW, later].map(
                |name| json!({"name":name, "version":"1.0.0", "kind":"flow", "here":"active"}),
            ),
        )
        .await;
    // Well before a timed retry, so only the flow list can have caused it.
    tokio::time::timeout(
        RENEWAL_RETRY / 3,
        until(following, "renewed with the flow", || {
            computer.latest()["renewed"] == true
        }),
    )
    .await
    .unwrap();
}

/// A persona from a hire keeps no separate list of what it was compiled with.
/// `extends: "base"` compiles through the same code as a hire does.
#[tokio::test]
async fn a_composed_persona_is_renewed_or_logged_once_but_never_asks_for_a_useless_edit() {
    let computer = Computer::new().await;
    let composed = |slug: &str, flows: Value| {
        computer.create(slug, json!({"extends":"base", "skills":[], "flows":flows}))
    };
    let first = composed("plain", json!([]));
    let stuck = composed("tidy", json!([{"flow":"board-tidy", "need":"optional"}]));
    for digest in [&first, &stuck] {
        let row = computer
            .runtime
            .store
            .private_persona(digest)
            .unwrap()
            .unwrap();
        let package = row.bytes.checked_package().unwrap();
        assert!(package.closure.get("resolved").is_none());
    }
    let version = |head_base| Installed {
        head_base,
        ..Default::default()
    };
    computer.install(&version("1.5.0")).await;
    let logs = LogCapture::default();
    tracing::subscriber::with_default(logs.clone(), || {
        let mut pass = RenewalPass::default();
        assert!(computer.runtime.renew_private_personas(&mut pass).saved);
        assert!(!computer.runtime.renew_private_personas(&mut pass).saved);
    });
    let mut rows = computer.rows();
    assert_eq!(rows.len(), 3);
    assert!(rows.iter().all(|row| row.get("update").is_none()));
    rows.retain(|row| row["renewed"] == true);
    let renewed = digest(&rows[0]);
    assert_eq!(rows[0]["name"], "local:persona-plain");
    assert_eq!(
        computer.instructions(&renewed),
        format!("{HEAD_BASE} 1.5.0\nSpeak gently.")
    );
    let refused: Vec<_> = logs
        .entries()
        .into_iter()
        .filter(|(_, fields)| fields.contains("a composed persona can't take over"))
        .collect();
    assert_eq!(refused.len(), 1, "{refused:?}");
    for part in ["local:persona-tidy", HEAD_BASE, "invalid_params"] {
        assert!(refused[0].1.contains(part), "{refused:?}");
    }

    computer.install(&version("2.0.0")).await;
    computer.start().await;
    assert_eq!(computer.rows().len(), 3);
    assert_eq!(computer.row(&renewed)["update"]["reason"], "major_version");
    assert!(computer.row(&stuck).get("update").is_none());
    let read = computer.read(&stuck);
    let kept = computer
        .save(&read, read["prompt"].as_str().unwrap())
        .unwrap();
    assert_eq!(kept["digest"], json!(stuck));

    // An edit does help a composed persona that compiles with the new major
    // version, so that one asks for it.
    let plain = composed("other", json!([]));
    computer.install(&version("3.0.0")).await;
    assert_eq!(
        computer.row(&plain)["update"],
        json!({"package":HEAD_BASE, "from":"2.0.0", "to":"3.0.0", "reason":"major_version"})
    );
}
